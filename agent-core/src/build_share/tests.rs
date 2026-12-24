use super::*;
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

const NOW: Duration = Duration::ZERO;

fn bytes(seed: u8) -> Vec<u8> {
    (0..100_000_u32)
        .map(|index| (index % 251) as u8 ^ seed)
        .collect()
}

fn write(path: &Path, content: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

/// A project with one nested linked worktree, both with `node_modules/a/lib.js`.
fn project() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let base = tempfile::tempdir().unwrap();
    let worktree = base.path().join(".agents/worktrees/one");
    let main = base.path().join("node_modules/a/lib.js");
    let copy = worktree.join("node_modules/a/lib.js");
    write(&main, &bytes(0));
    write(&copy, &bytes(0));
    link_worktree(&worktree, base.path());
    (base, main, copy)
}

fn link_worktree(worktree: &Path, repository: &Path) {
    let git_dir = repository.join(".git/worktrees/one");
    write(
        &worktree.join(".git"),
        format!("gitdir: {}\n", git_dir.display()).as_bytes(),
    );
}

/// Waits for passes of other tests, which share the lock.
fn pass(base: &Path, quiet: Duration) -> BuildShareResult {
    loop {
        match share_build_folders_after(base, quiet) {
            Err(error) if crate::lock::is_lock_contention(&error) => {
                std::thread::sleep(Duration::from_millis(5));
            }
            result => return result.unwrap(),
        }
    }
}

/// Runs a pass, or returns `None` where the filesystem cannot share blocks. CI
/// sets the variable on a Btrfs volume, so the Linux path cannot go untested.
fn share(base: &Path) -> Option<BuildShareResult> {
    let result = pass(base, NOW);
    let required = cfg!(target_os = "macos")
        || std::env::var_os("FEANORFS_TEST_REQUIRES_BLOCK_SHARING").is_some();
    assert!(!required || result.supported);
    result.supported.then_some(result)
}

fn times(path: &Path) -> (i64, i64) {
    let metadata = fs::metadata(path).unwrap();
    (metadata.mtime(), metadata.mtime_nsec())
}

#[test]
fn identical_files_share_blocks_and_keep_everything_visible() {
    let (base, main, copy) = project();
    let folder = copy.parent().unwrap();
    fs::set_permissions(&copy, fs::Permissions::from_mode(0o555)).unwrap();
    write(&folder.join("changed.js"), &bytes(1));
    write(&main.with_file_name("changed.js"), &bytes(2));
    write(&folder.join("small.js"), b"small");
    write(&main.with_file_name("small.js"), b"small");
    #[cfg(target_os = "macos")]
    let attribute = |arguments: &[&str]| {
        let output = std::process::Command::new("/usr/bin/xattr")
            .args(arguments)
            .arg(&copy)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        output.stdout
    };
    #[cfg(target_os = "macos")]
    {
        fs::set_permissions(&copy, fs::Permissions::from_mode(0o755)).unwrap();
        attribute(&["-w", "com.example.kept", "value"]);
        fs::set_permissions(&copy, fs::Permissions::from_mode(0o555)).unwrap();
    }
    let old = SystemTime::UNIX_EPOCH + Duration::new(1_000_000_000, 123_456_789);
    fs::File::open(&copy).unwrap().set_modified(old).unwrap();
    let before = (times(&copy), times(folder), times(folder.parent().unwrap()));
    let main_inode = fs::metadata(&main).unwrap().ino();

    let Some(result) = share(base.path()) else {
        return;
    };

    assert_eq!((result.folders_checked, result.files_shared), (1, 1));
    assert!(result.bytes_reclaimed >= 100_000);
    assert_eq!(fs::read(&copy).unwrap(), bytes(0));
    assert_eq!(fs::read(folder.join("changed.js")).unwrap(), bytes(1));
    assert_eq!(fs::metadata(&copy).unwrap().mode() & 0o777, 0o555);
    assert_eq!(
        (times(&copy), times(folder), times(folder.parent().unwrap())),
        before
    );
    #[cfg(target_os = "macos")]
    assert_eq!(attribute(&["-p", "com.example.kept"]), b"value\n");
    assert_eq!(fs::metadata(&main).unwrap().ino(), main_inode);
    assert_eq!(fs::read_dir(folder.parent().unwrap()).unwrap().count(), 1);

    // Later writes stay private to the file they touch.
    fs::write(&main, b"rewritten").unwrap();
    assert_eq!(fs::read(&copy).unwrap(), bytes(0));
}

#[test]
fn unchanged_folders_are_not_compared_again() {
    let (base, main, copy) = project();
    let Some(first) = share(base.path()) else {
        return;
    };
    assert_eq!(first.folders_checked, 1);
    assert_eq!(share(base.path()).unwrap().folders_checked, 0);

    write(&copy.with_file_name("new.js"), &bytes(3));
    write(&main.with_file_name("new.js"), &bytes(3));
    let changed = share(base.path()).unwrap();
    assert_eq!(changed.folders_checked, 1);
    #[cfg(target_os = "macos")]
    assert_eq!(changed.files_shared, 1);
    assert_eq!(share(base.path()).unwrap().folders_checked, 0);
}

#[test]
fn recent_changes_wait_for_a_later_pass() {
    let (base, _, copy) = project();
    let inode = fs::metadata(&copy).unwrap().ino();
    let result = pass(base.path(), Duration::from_secs(3_600));
    assert_eq!(result.files_shared, 0);
    assert_eq!(fs::metadata(&copy).unwrap().ino(), inode);
    if let Some(later) = share(base.path()) {
        assert_eq!(later.files_shared, 1);
    }
}

#[test]
fn a_file_open_for_writing_keeps_its_edits() {
    let (base, _, copy) = project();
    let inode = fs::metadata(&copy).unwrap().ino();
    let mut writer = fs::OpenOptions::new().append(true).open(&copy).unwrap();

    let Some(result) = share(base.path()) else {
        return;
    };
    writer.write_all(b"late").unwrap();

    assert_eq!(fs::metadata(&copy).unwrap().ino(), inode);
    assert!(fs::read(&copy).unwrap().ends_with(b"late"));
    // Linux shares in place, which an open file does not prevent.
    assert_eq!(result.files_shared, u64::from(!cfg!(target_os = "macos")));
}

#[cfg(target_os = "macos")]
fn staged_folders(state: &Path) -> Vec<PathBuf> {
    let mut found = fs::read_dir(state)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    found.sort();
    found
}

/// Covers programs that act between a swap and the final check.
#[cfg(target_os = "macos")]
#[test]
fn edits_made_during_a_swap_are_never_lost() {
    let (_base, main, copy) = project();
    let state = tempfile::tempdir().unwrap();
    let names = [
        "edited", "held", "mapped", "replaced", "moved", "both", "quiet", "hidden", "sealed",
    ];
    let folder = copy.parent().unwrap();
    for name in names {
        write(&main.with_file_name(name), &bytes(7));
        write(&folder.join(name), &bytes(7));
    }
    let root = directory::Directory::open(folder).unwrap();
    let source = directory::Directory::open(main.parent().unwrap()).unwrap();
    let staging = platform::Staging::open(state.path()).unwrap();
    let mut sharer = platform::Sharer::new(&root, &staging);
    for name in names {
        let name = std::ffi::CString::new(name).unwrap();
        let stamp = directory::Stamp::new(&root.stat(&name).unwrap());
        let outcome = sharer.share(&source, &root, Path::new(""), &name, &stamp);
        assert!(matches!(outcome, Ok(walk::Outcome::Shared)));
    }
    sharer.swap_prepared();

    // The staging folder now holds the old files. Opening one there stands for
    // a program that opened it before the swap.
    let old = |index: usize| {
        let name = format!("build-share-staging/s{index}-{}", names[index]);
        let mut options = fs::OpenOptions::new();
        options
            .read(true)
            .append(true)
            .open(state.path().join(name))
            .unwrap()
    };
    old(0).write_all(b"late").unwrap();
    let mut held = old(1);
    // Maps the first page and closes the file. SAFETY: the file stays large enough.
    let map = |index: usize| unsafe {
        use std::os::fd::AsRawFd as _;
        let (file, access) = (old(index), libc::PROT_READ | libc::PROT_WRITE);
        let start = std::ptr::null_mut();
        let page = libc::mmap(start, 4096, access, libc::MAP_SHARED, file.as_raw_fd(), 0);
        assert_ne!(page, libc::MAP_FAILED);
        page.cast::<u8>()
    };
    let page = map(2);
    let sealed = map(8);
    // SAFETY: the page is mapped for writing until the second call.
    unsafe {
        sealed.write(b'!');
        assert_eq!(libc::mprotect(sealed.cast(), 4096, libc::PROT_READ), 0);
    }
    write(&folder.join("new"), b"newer");
    fs::rename(folder.join("new"), folder.join("replaced")).unwrap();
    old(3).write_all(b"late").unwrap();
    fs::rename(folder.join("moved"), folder.join("moved.1")).unwrap();
    old(4).write_all(b"late").unwrap();
    let mut hidden = old(7);
    let modified = hidden.metadata().unwrap().modified().unwrap();
    hidden.write_all(b"late").unwrap();
    hidden.set_modified(modified).unwrap();
    drop(hidden);
    fs::rename(folder.join("hidden"), folder.join("hidden.1")).unwrap();
    // One program holds the old file, another one opened the new file.
    let mut both = (
        old(5),
        fs::OpenOptions::new()
            .append(true)
            .open(folder.join("both"))
            .unwrap(),
    );

    assert_eq!(sharer.finish().files, 1);
    held.write_all(b"later").unwrap();
    // SAFETY: the page is still mapped.
    unsafe { page.write(b'!') };
    both.0.write_all(b"first").unwrap();
    both.1.write_all(b"second").unwrap();
    drop(staging);

    assert!(fs::read(folder.join("edited")).unwrap().ends_with(b"late"));
    assert!(fs::read(folder.join("held")).unwrap().ends_with(b"later"));
    assert!(fs::read(folder.join("mapped")).unwrap().starts_with(b"!"));
    assert!(fs::read(folder.join("sealed")).unwrap().starts_with(b"!"));
    assert_eq!(fs::read(folder.join("replaced")).unwrap(), b"newer");
    assert_eq!(fs::read(folder.join("moved.1")).unwrap(), bytes(7));
    assert!(fs::read(folder.join("both")).unwrap().ends_with(b"first"));
    assert_eq!(fs::read(folder.join("quiet")).unwrap(), bytes(7));
    // Edits without a path of their own are kept next to the staging folder.
    let kept = staged_folders(state.path());
    assert_eq!(kept.len(), 1);
    let files = staged_folders(&kept[0]);
    let contents = files
        .iter()
        .map(|path| fs::read(path).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(contents.len(), 4, "{files:?}");
    assert!(contents[..3]
        .iter()
        .all(|content| content.ends_with(b"late")));
    assert!(contents[3].ends_with(b"second"));
}

#[cfg(target_os = "macos")]
#[test]
fn only_untouched_leftovers_of_an_interrupted_pass_are_deleted() {
    let state = tempfile::tempdir().unwrap();
    let staging = state.path().join("build-share-staging");
    let old = SystemTime::now() - Duration::from_secs(3_600);
    for name in ["s0-old", "s1-written", "s2-open", "k3-kept"] {
        write(&staging.join(name), name.as_bytes());
        fs::File::open(staging.join(name))
            .unwrap()
            .set_modified(old)
            .unwrap();
    }
    fs::write(staging.join("s1-written"), b"edit").unwrap();
    let open = fs::OpenOptions::new()
        .append(true)
        .open(staging.join("s2-open"))
        .unwrap();

    drop(platform::Staging::open(state.path()).unwrap());
    drop(open);

    let kept = staged_folders(state.path());
    assert_eq!(kept.len(), 1);
    let names = staged_folders(&kept[0]);
    let expected = ["k3-kept", "s1-written", "s2-open"].map(|name| kept[0].join(name));
    assert_eq!(names, expected);
}

/// Access lists and quarantine flags cannot be copied faithfully.
#[cfg(target_os = "macos")]
#[test]
fn files_with_special_attributes_are_left_alone() {
    let (base, main, copy) = project();
    let folder = copy.parent().unwrap();
    let run = |program: &str, arguments: &[&str], path: &Path| {
        let status = std::process::Command::new(program)
            .args(arguments)
            .arg(path)
            .status();
        assert!(status.unwrap().success());
    };
    for name in ["listed", "flagged"] {
        write(&main.with_file_name(name), &bytes(8));
        write(&folder.join(name), &bytes(8));
    }
    run(
        "/bin/chmod",
        &["+a", "everyone deny delete"],
        &folder.join("listed"),
    );
    let quarantine = ["-w", "com.apple.quarantine", "0081;00000000;Test;"];
    run(
        "/usr/bin/xattr",
        &quarantine,
        &main.with_file_name("flagged"),
    );

    assert_eq!(share(base.path()).unwrap().files_shared, 1);

    let output = std::process::Command::new("/usr/bin/xattr")
        .arg(folder.join("flagged"))
        .output();
    assert!(!String::from_utf8_lossy(&output.unwrap().stdout).contains("quarantine"));
    let output = std::process::Command::new("/bin/ls")
        .arg("-le")
        .arg(folder.join("listed"))
        .output();
    assert!(String::from_utf8_lossy(&output.unwrap().stdout).contains("deny delete"));
}

/// Deleting a build folder must work while a pass runs over it.
#[test]
fn nothing_is_ever_added_to_a_build_folder() {
    let (base, _, copy) = project();
    let folder = copy.parent().unwrap();
    fs::set_permissions(folder, fs::Permissions::from_mode(0o555)).unwrap();
    if share(base.path()).is_some() {
        // A folder that cannot be changed is not compared again and again.
        assert_eq!(pass(base.path(), NOW).folders_checked, 0);
    }
    fs::set_permissions(folder, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(fs::read(&copy).unwrap(), bytes(0));
    assert_eq!(fs::read_dir(folder).unwrap().count(), 1);
}

#[cfg(target_os = "macos")]
#[test]
fn files_rewritten_in_place_are_left_alone() {
    let (base, _, copy) = project();
    let inode = fs::metadata(&copy).unwrap().ino();
    let later = SystemTime::now() + Duration::from_secs(120);
    fs::File::open(&copy).unwrap().set_modified(later).unwrap();
    let base = base.path();
    let groups = group_build_folders(base, base).unwrap();
    let state = tempfile::tempdir().unwrap();
    let (result, _) = share_groups(&groups, state.path(), &CheckedFolders::new(), later).unwrap();
    assert_eq!(result.files_shared, 0);
    assert_eq!(fs::metadata(&copy).unwrap().ino(), inode);
}

#[test]
fn links_are_neither_followed_nor_broken() {
    let (base, main, copy) = project();
    let folder = copy.parent().unwrap();
    let store = base.path().join("store.js");
    write(&store, &bytes(4));
    write(&main.with_file_name("hard.js"), &bytes(4));
    fs::hard_link(&store, folder.join("hard.js")).unwrap();
    write(&main.with_file_name("soft.js"), &bytes(4));
    std::os::unix::fs::symlink(&store, folder.join("soft.js")).unwrap();
    let outside = tempfile::tempdir().unwrap();
    write(&outside.path().join("b/lib.js"), &bytes(5));
    write(&base.path().join("node_modules/b/lib.js"), &bytes(5));
    std::os::unix::fs::symlink(outside.path().join("b"), folder.parent().unwrap().join("b"))
        .unwrap();
    let inode = |path: &Path| fs::symlink_metadata(path).unwrap().ino();
    let watched = [
        folder.join("hard.js"),
        folder.join("soft.js"),
        outside.path().join("b/lib.js"),
    ];
    let before = watched.each_ref().map(|path| inode(path));

    let Some(result) = share(base.path()) else {
        return;
    };
    assert_eq!(result.files_shared, 1);
    assert_eq!(watched.each_ref().map(|path| inode(path)), before);
    assert_eq!(fs::metadata(&store).unwrap().nlink(), 2);
}

#[test]
fn worktrees_share_with_each_other_and_with_the_checkout_they_came_from() {
    let (base, main, copy) = project();
    let only = |root: &Path| root.join("apps/web/dist/bundle.js");
    let first = base.path().join(".agents/worktrees/one");
    let second = base.path().join(".agents/worktrees/two");
    link_worktree(&second, base.path());
    write(&only(&first), &bytes(6));
    write(&only(&second), &bytes(6));
    let Some(result) = share(base.path()) else {
        return;
    };
    assert_eq!(result.files_shared, 2);

    // A linked worktree mirrored as its own workspace, next to its repository.
    fs::create_dir_all(base.path().join(".git/worktrees/one")).unwrap();
    let sibling = tempfile::tempdir().unwrap();
    link_worktree(sibling.path(), base.path());
    let copied = sibling.path().join("node_modules/a/lib.js");
    write(&copied, &bytes(0));
    let inode = fs::metadata(&main).unwrap().ino();
    assert_eq!(share(sibling.path()).unwrap().files_shared, 1);
    assert_eq!(fs::metadata(&main).unwrap().ino(), inode);
    assert_eq!(fs::read(&copied).unwrap(), fs::read(&copy).unwrap());
}

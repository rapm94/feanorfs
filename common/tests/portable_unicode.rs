use feanorfs_common::is_safe_rel_path;

#[test]
fn rejects_jj_metadata_paths() {
    assert!(!is_safe_rel_path(".jj"));
    assert!(!is_safe_rel_path("folder/.Jj"));
}

#[test]
fn requires_unicode_nfc_normalization() {
    assert!(is_safe_rel_path("café.txt"));
    assert!(!is_safe_rel_path("cafe\u{301}.txt"));
    assert!(is_safe_rel_path("folder/café.txt"));
    assert!(!is_safe_rel_path("folder/cafe\u{301}.txt"));
}

#[test]
fn handles_portable_windows_device_names() {
    let cases = [
        ("CoM1", false),
        ("cOm2.txt", false),
        ("Com3", false),
        ("folder/CoM4.log", false),
        ("a/b/cOm5.tar.gz", false),
        ("CoM6.txt", false),
        ("nested/CoM7", false),
        ("nested/deeper/Com8.txt", false),
        ("CoM9", false),
        ("LpT1", false),
        ("lPt2.txt", false),
        ("Lpt3", false),
        ("folder/LpT4.log", false),
        ("a/b/lPt5.tar.gz", false),
        ("LpT6.txt", false),
        ("nested/LpT7", false),
        ("nested/deeper/Lpt8.txt", false),
        ("LpT9", false),
        ("cOm¹.txt", false),
        ("CoM²", false),
        ("folder/CoM³.log", false),
        ("LpT¹", false),
        ("lPt².txt", false),
        ("dir/lPt³", false),
        ("CONIN$", false),
        ("nested/conout$.txt", false),
        ("COM0", true),
        ("LPT10", true),
        ("auxx", true),
        ("日本語.txt", true),
    ];
    for &(path, expected) in &cases {
        assert_eq!(is_safe_rel_path(path), expected, "{}", path);
    }
}

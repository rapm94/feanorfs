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

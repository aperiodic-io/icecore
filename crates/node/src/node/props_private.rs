use super::*;
use std::os::unix::fs::PermissionsExt;

/// Why: `init` writes the cluster's token into its directory. A rerun over a
/// directory and files others can read leaves them the operator's alone, and a link at a
/// file's name is replaced, not written through to what it points at.
#[test]
fn init_s_files_are_the_operator_s_alone_and_never_written_through_a_link() {
    let root = tempfile::tempdir().unwrap();
    let (dir, file) = (root.path().join("d"), root.path().join("d/c.json"));
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    private_dir(&dir).unwrap();
    private_file(&file, b"one").unwrap();
    assert_eq!((mode(&dir), mode(&file)), (0o700, 0o600));
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
    private_dir(&dir).unwrap();
    private_file(&file, b"two").unwrap();
    assert_eq!((mode(&dir), mode(&file)), (0o700, 0o600));
    assert_eq!(std::fs::read(&file).unwrap(), b"two");
    let other = root.path().join("other");
    std::fs::write(&other, b"theirs").unwrap();
    std::fs::remove_file(&file).unwrap();
    std::os::unix::fs::symlink(&other, &file).unwrap();
    private_file(&file, b"three").unwrap();
    assert_eq!(std::fs::read(&other).unwrap(), b"theirs");
    assert!(!std::fs::symlink_metadata(&file).unwrap().is_symlink());
    assert_eq!(
        (mode(&file), std::fs::read(&file).unwrap()),
        (0o600, b"three".to_vec())
    );
}

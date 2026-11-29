use std::{
    collections::BTreeMap,
    env, fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
};

pub fn helper_base(env_var: &str) -> Option<PathBuf> {
    env::var_os(env_var).map(PathBuf::from)
}

pub fn run_helper(env_var: &str, name: &str, base: &Path) {
    let output = Command::new(env::current_exe().unwrap())
        .args(["--ignored", "--exact", name, "--nocapture"])
        .env(env_var, base)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "helper {name} failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

pub fn tree_contents(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let mut entries: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap())
            .collect();
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let path = entry.path();
            if path.is_dir() {
                visit(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }

    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

pub fn assert_read_only_unchanged(env_var: &str, helper: &str, base: &Path) {
    let before = tree_contents(base);
    let guard = ReadOnlyTreeGuard::lock(base);
    run_helper(env_var, helper, base);
    let after = tree_contents(base);
    drop(guard);
    assert_eq!(before, after);
}

struct ReadOnlyTreeGuard<'a>(&'a Path);

impl<'a> ReadOnlyTreeGuard<'a> {
    fn lock(root: &'a Path) -> Self {
        make_tree_read_only(root);
        Self(root)
    }
}

impl Drop for ReadOnlyTreeGuard<'_> {
    fn drop(&mut self) {
        make_tree_writable(self.0);
    }
}

fn make_tree_read_only(root: &Path) {
    fn visit(path: &Path) {
        if path.is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                visit(&entry.unwrap().path());
            }
            fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
        } else {
            fs::set_permissions(path, fs::Permissions::from_mode(0o444)).unwrap();
        }
    }
    visit(root);
}

fn make_tree_writable(root: &Path) {
    fn visit(path: &Path) {
        if path.is_dir() {
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
            for entry in fs::read_dir(path).unwrap() {
                visit(&entry.unwrap().path());
            }
        } else {
            fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
        }
    }
    visit(root);
}

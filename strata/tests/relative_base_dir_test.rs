//! Fallible ambient constructors report an unresolvable base directory.

use std::process::Command;
use vsdb::{
    InstanceId, MapxRaw, Namespace, SlotDex64, VecDex, VecDexL2, VsdbError,
    vecdex::{
        HnswConfig,
        distance::{DistanceMetric, L2},
    },
};

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
struct NamespaceAwareMetric;

impl Default for NamespaceAwareMetric {
    fn default() -> Self {
        // Must only run after the ambient namespace opened successfully.
        let _ = Namespace::current();
        Self
    }
}

impl DistanceMetric for NamespaceAwareMetric {
    fn distance(&self, a: &[f32], b: &[f32]) -> f32 {
        L2.distance(a, b)
    }
}

#[test]
fn ambient_constructors_report_a_missing_working_directory() {
    const CHILD_ROLE: &str = "VSDB_RELATIVE_BASE_CHILD";
    if std::env::var_os(CHILD_ROLE).is_some() {
        let cwd = std::env::temp_dir()
            .join(format!("vsdb-relative-base-{}", std::process::id()));
        std::fs::create_dir_all(&cwd).unwrap();
        std::env::set_current_dir(&cwd).unwrap();
        // `VSDB_BASE_DIR` is relative; with the working directory gone it
        // cannot be anchored. Fallible constructors must return the I/O
        // error instead of panicking through the infallible getter.
        std::fs::remove_dir(&cwd).unwrap();

        let config = HnswConfig {
            dim: 1,
            ..Default::default()
        };
        assert!(matches!(
            SlotDex64::<u64>::new(16, false),
            Err(VsdbError::Io(_))
        ));
        assert!(matches!(
            VecDexL2::<u64>::new(config.clone()),
            Err(VsdbError::Io(_))
        ));
        assert!(matches!(
            VecDexL2::<u64>::new_with_metric(L2, config.clone()),
            Err(VsdbError::Io(_))
        ));
        // A namespace-aware metric default must not run before the fallible
        // ambient namespace open has reported its error.
        assert!(matches!(
            VecDex::<u64, NamespaceAwareMetric>::new(config),
            Err(VsdbError::Io(_))
        ));
        // Every fallible namespace operation resolves the base directory
        // through its fallible getter instead of panicking.
        assert!(matches!(Namespace::open(0), Err(VsdbError::Io(_))));
        assert!(matches!(Namespace::open(1), Err(VsdbError::Io(_))));
        assert!(matches!(Namespace::create(), Err(VsdbError::Io(_))));
        assert!(matches!(Namespace::list(), Err(VsdbError::Io(_))));
        assert!(matches!(Namespace::destroy(1), Err(VsdbError::Io(_))));
        assert!(matches!(
            Namespace::relocate(1, "target"),
            Err(VsdbError::Io(_))
        ));
        assert!(matches!(
            MapxRaw::from_meta(InstanceId::new(4096_0000, 1)),
            Err(VsdbError::Io(_))
        ));
        return;
    }

    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ambient_constructors_report_a_missing_working_directory",
            "--nocapture",
        ])
        .env(CHILD_ROLE, "1")
        .env("VSDB_BASE_DIR", "relative-base")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "child stdout:\n{}\nchild stderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

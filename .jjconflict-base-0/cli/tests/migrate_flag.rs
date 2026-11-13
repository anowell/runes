//! Without the `migrate-jj` feature, `store doctor --from-jj` says how to
//! get a build that has it (rn-uf6).
#![cfg(not(feature = "migrate-jj"))]

mod support;
use support::TestEnv;

#[test]
fn from_jj_needs_the_feature() {
    let env = TestEnv::new("migrate-flag");
    let out = env
        .runes()
        .args(["store", "doctor", "proj", "--from-jj"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--features migrate-jj"), "{err}");
}

//! Merge protocol v1: the comment and field resolvers on real stores.

mod support_merge;
use support_merge::*;

#[test]
fn comment_order_same_hash_both_orders() {
    let rs = replicas("corder", 2);
    rs[0].edit(|t| comment(t, "from r0"), "u0", T0 + 10);
    rs[1].edit(|t| comment(t, "from r1"), "u1", T0 + 20);
    rs[0].pull(&rs[1], false);
    rs[1].pull(&rs[0], true);
    assert!(has_markers(&rs[0].read(PATH)), "{}", rs[0].read(PATH));
    let a = rs[0].resolve();
    let b = rs[1].resolve();
    assert_eq!(a.resolutions.len(), 1, "{a:?}");
    assert_eq!(a.resolutions[0].change, b.resolutions[0].change);
    let text = assert_converged(&rs);
    assert!(
        text.contains("from r0") && text.contains("from r1"),
        "{text}"
    );
    assert_eq!(rs[0].read(PATH), text);
}

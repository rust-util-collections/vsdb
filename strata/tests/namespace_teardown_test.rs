//! Explicit namespace constructors keep their placement during TLS teardown.

mod common;

use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use vsdb::{
    DEFAULT_NS_ID, DagMapRaw, MapxRaw, Namespace, Orphan, PersistentBTree, VerMap,
};

struct Observed {
    ver_map: AtomicU64,
    btree: AtomicU64,
    orphan: AtomicU64,
    dag: AtomicU64,
}

impl Observed {
    fn new() -> Self {
        Self {
            ver_map: AtomicU64::new(u64::MAX),
            btree: AtomicU64::new(u64::MAX),
            orphan: AtomicU64::new(u64::MAX),
            dag: AtomicU64::new(u64::MAX),
        }
    }
}

struct Finalizer {
    ns: Namespace,
    observed: Arc<Observed>,
}

impl Drop for Finalizer {
    fn drop(&mut self) {
        let ver_map = VerMap::<u64, u64>::new_in(&self.ns);
        self.observed
            .ver_map
            .store(ver_map.namespace().id(), Ordering::SeqCst);
        let btree = PersistentBTree::new_in(&self.ns);
        self.observed
            .btree
            .store(btree.namespace().id(), Ordering::SeqCst);
        let orphan = Orphan::new_in(&self.ns, 7u64);
        self.observed
            .orphan
            .store(orphan.namespace().id(), Ordering::SeqCst);
        let dag = DagMapRaw::new_in(&self.ns, None);
        self.observed
            .dag
            .store(dag.namespace().id(), Ordering::SeqCst);
    }
}

thread_local! {
    static FINALIZER: RefCell<Option<Finalizer>> = const { RefCell::new(None) };
}

#[test]
fn explicit_constructors_keep_their_namespace_during_tls_teardown() {
    common::setup();
    let ns = Namespace::create().unwrap();
    let ns_id = ns.id();
    let observed = Arc::new(Observed::new());
    let child_ns = ns.clone();
    let child_observed = Arc::clone(&observed);

    std::thread::spawn(move || {
        // Register the finalizer before the ambient stack so teardown
        // destroys the stack first and the finalizer runs without it.
        FINALIZER.with(|slot| {
            slot.replace(Some(Finalizer {
                ns: child_ns,
                observed: child_observed,
            }));
        });
        let _ = Namespace::current();
    })
    .join()
    .unwrap();

    assert_eq!(
        (
            observed.ver_map.load(Ordering::SeqCst),
            observed.btree.load(Ordering::SeqCst),
            observed.orphan.load(Ordering::SeqCst),
            observed.dag.load(Ordering::SeqCst),
        ),
        (ns_id, ns_id, ns_id, ns_id)
    );

    drop(ns);
    Namespace::close_by_id(ns_id).unwrap();
    Namespace::destroy(ns_id).unwrap();
}

#[test]
fn scope_in_finalizer_keeps_requested_namespace() {
    struct Finalizer {
        ns: Namespace,
        observed: Arc<AtomicU64>,
        outside: Arc<AtomicU64>,
    }
    impl Drop for Finalizer {
        fn drop(&mut self) {
            let requested = self.ns.id();
            let placed = self.ns.scope(|| MapxRaw::new().namespace().id());
            assert_eq!(placed, requested);
            self.observed.store(placed, Ordering::SeqCst);
            // The fallback frame was popped: a read outside the scope must
            // select the default namespace again.
            self.outside
                .store(Namespace::current().id(), Ordering::SeqCst);
        }
    }

    thread_local! {
        static FINALIZER: RefCell<Option<Finalizer>> = const { RefCell::new(None) };
    }

    common::setup();
    // Keep the default namespace open so the finalizer's fallback read does
    // not bootstrap it during TLS teardown.
    let _ = Namespace::default_ns();
    let ns = Namespace::create().unwrap();
    let ns_id = ns.id();
    let observed = Arc::new(AtomicU64::new(u64::MAX));
    let outside = Arc::new(AtomicU64::new(u64::MAX));
    let child_ns = ns.clone();
    let child_observed = Arc::clone(&observed);
    let child_outside = Arc::clone(&outside);

    std::thread::spawn(move || {
        // Register the finalizer before the ambient stack so teardown
        // destroys the stack first and the finalizer runs without it.
        FINALIZER.with(|slot| {
            slot.replace(Some(Finalizer {
                ns: child_ns,
                observed: child_observed,
                outside: child_outside,
            }));
        });
        let _ = Namespace::current();
    })
    .join()
    .unwrap();

    assert_eq!(observed.load(Ordering::SeqCst), ns_id);
    assert_eq!(outside.load(Ordering::SeqCst), DEFAULT_NS_ID);

    drop(ns);
    Namespace::close_by_id(ns_id).unwrap();
    Namespace::destroy(ns_id).unwrap();
}

#[test]
fn dag_root_in_finalizer_uses_os_randomness() {
    struct Finalizer {
        ns: Namespace,
        observed: Arc<AtomicBool>,
    }
    impl Drop for Finalizer {
        fn drop(&mut self) {
            let dag = DagMapRaw::new_in(&self.ns, None);
            self.observed
                .store(dag.namespace().id() == self.ns.id(), Ordering::SeqCst);
        }
    }

    thread_local! {
        static FINALIZER: RefCell<Option<Finalizer>> = const { RefCell::new(None) };
    }

    common::setup();
    let ns = Namespace::create().unwrap();
    let ns_id = ns.id();
    let observed = Arc::new(AtomicBool::new(false));
    let child_ns = ns.clone();
    let child_observed = Arc::clone(&observed);

    std::thread::spawn(move || {
        // The finalizer is registered before rand's thread-local generator,
        // so rand's destructor runs first and the finalizer sees it gone.
        FINALIZER.with(|slot| {
            slot.replace(Some(Finalizer {
                ns: child_ns,
                observed: child_observed,
            }));
        });
        let _ = rand::random::<u64>();
    })
    .join()
    .unwrap();

    assert!(observed.load(Ordering::SeqCst));

    drop(ns);
    Namespace::close_by_id(ns_id).unwrap();
    Namespace::destroy(ns_id).unwrap();
}

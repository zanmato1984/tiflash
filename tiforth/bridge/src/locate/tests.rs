// Real bound expression, BP source/pipe/sink and terminal; only the memory service and native caller are fixtures.
use super::*;
use crate::failure::tests::{assert_failed, take_through_abi};
use tiforth_test_host::TestHost;

unsafe extern "C" fn drop_literal(ptr: *mut c_void) {
    drop(unsafe { Box::from_raw(ptr.cast::<u8>()) });
}

#[derive(Default)]
struct Caller {
    // Record only the physical signed result slots; logical cardinality is transported separately.
    pages: Vec<(usize, Vec<Option<i64>>)>,
}

unsafe extern "C" fn receive(
    raw: *mut c_void,
    values: *const i64,
    validity: *const u8,
    bit: usize,
    physical: usize,
    logical: usize,
) -> i32 {
    let caller = unsafe { &mut *raw.cast::<Caller>() };
    let slots = (0..physical)
        .map(|i| {
            let valid = validity.is_null()
                || unsafe { *validity.add((bit + i) / 8) & (1 << ((bit + i) % 8)) != 0 };
            valid.then(|| unsafe { *values.add(i) })
        })
        .collect();
    caller.pages.push((logical, slots));
    0
}

fn fragment(host: &Arc<TestHost>, tracing: bool, literal: u8) -> FlashLocate {
    let byte = Box::into_raw(Box::new(literal));
    build(
        NativeLiteral {
            data: byte,
            size: 1,
            owner: byte.cast(),
            drop_owner: drop_literal,
        },
        63,
        host.memory(),
        tracing,
    )
    .unwrap()
}

#[test]
fn repeated_scalar_and_null_at_actual_dispatch_use_a_single_slot_and_grant() {
    // Each length has room for just one physical packed scalar. A hidden dense input or result fails.
    let host = TestHost::new(arrow_buffer::alloc::ALIGNMENT);
    let mut fragment = fragment(&host, true, 0xff);
    let mut trace = Trace::default();
    let mut caller = Caller::default();
    let ptr = (&mut caller as *mut Caller).cast();
    let mut hay = [0xa1; 21];
    hay[19] = 0xff;
    hay[20] = 0;
    for &rows in &[1, 32, 320] {
        for &null in &[0u8, 1] {
            let ends = [21];
            let nulls = [null];
            let page = LocatePage::borrowed(&hay, &ends, &nulls, rows, true);
            assert_eq!(
                fragment
                    .step(Some(&page), ptr, receive, Some(&mut trace))
                    .unwrap(),
                0
            );
            let d = trace.dispatch;
            assert!(d.scalar);
            assert_eq!(
                (d.logical_rows, d.physical_rows, d.physical_nulls),
                (rows, 1, usize::from(null))
            );
            assert_eq!((d.first_slot, d.last_slot, d.payload_bytes), (0, 0, 20));
            assert_eq!(
                caller.pages.last(),
                Some(&(rows, vec![(null == 0).then_some(20)]))
            );
            assert_eq!(
                (trace.pipe_calls, trace.sink_pages),
                (caller.pages.len(), caller.pages.len())
            );
            let stats = host.stats();
            assert_eq!(
                (stats.allocations, stats.releases, stats.live_bytes),
                (caller.pages.len(), caller.pages.len(), 0)
            );
        }
    }
    assert_eq!(
        fragment.step(None, ptr, receive, Some(&mut trace)).unwrap(),
        1
    );
    assert!(fragment.step(None, ptr, receive, Some(&mut trace)).is_err());
    assert_eq!(
        (trace.pipe_calls, trace.sink_pages, caller.pages.len()),
        (6, 6, 6)
    );
}

#[test]
fn direct_and_observed_pipes_accept_mixed_shapes_in_one_fragment() {
    for tracing in [false, true] {
        let host = TestHost::new(1024);
        let mut fragment = fragment(&host, tracing, 0xff);
        let mut trace = Trace::default();
        let mut caller = Caller::default();
        let ptr = (&mut caller as *mut Caller).cast();
        let single = [0xff, 0];
        let ends = [2];
        let nulls = [0];
        let two = [0, 0, 0xff, 0];
        let two_ends = [1, 4];
        let two_nulls = [1, 0];
        for page in [
            LocatePage::borrowed(&single, &ends, &nulls, 1, false),
            LocatePage::borrowed(&single, &ends, &nulls, 32, true),
            LocatePage::borrowed(&two, &two_ends, &two_nulls, 2, false),
        ] {
            assert_eq!(
                fragment
                    .step(Some(&page), ptr, receive, tracing.then_some(&mut trace))
                    .unwrap(),
                0
            );
            if tracing {
                assert_eq!(trace.dispatch.scalar, page.constant);
            }
        }
        assert_eq!(
            fragment
                .step(None, ptr, receive, tracing.then_some(&mut trace))
                .unwrap(),
            1
        );
        assert_eq!(
            caller.pages,
            [
                (1, vec![Some(1)]),
                (32, vec![Some(1)]),
                (2, vec![None, Some(2)])
            ]
        );
        assert_eq!(host.stats().live_bytes, 0);
    }
}

#[test]
fn closing_one_execution_keeps_another_literal_and_account_live() {
    for tracing in [false, true] {
        let (left_host, right_host) = (TestHost::new(1024), TestHost::new(1024));
        let (mut left, mut right) = (
            fragment(&left_host, tracing, 0xff),
            fragment(&right_host, tracing, b'b'),
        );
        let mut left_out = Caller::default();
        let mut right_out = Caller::default();
        let (left_ptr, right_ptr) = (
            (&mut left_out as *mut Caller).cast(),
            (&mut right_out as *mut Caller).cast(),
        );
        let (mut left_trace, mut right_trace) = (Trace::default(), Trace::default());
        let input = LocatePage::borrowed(&[0xff, b'b', 0], &[3], &[0], 32, true);
        assert_eq!(
            right
                .step(
                    Some(&input),
                    right_ptr,
                    receive,
                    tracing.then_some(&mut right_trace)
                )
                .unwrap(),
            0
        );
        assert_eq!(
            left.step(
                Some(&input),
                left_ptr,
                receive,
                tracing.then_some(&mut left_trace)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            left.step(None, left_ptr, receive, tracing.then_some(&mut left_trace))
                .unwrap(),
            1
        );
        drop(left);
        assert_eq!(
            right
                .step(
                    Some(&input),
                    right_ptr,
                    receive,
                    tracing.then_some(&mut right_trace)
                )
                .unwrap(),
            0
        );
        assert_eq!(
            right
                .step(
                    None,
                    right_ptr,
                    receive,
                    tracing.then_some(&mut right_trace)
                )
                .unwrap(),
            1
        );
        assert_eq!(left_out.pages, [(32, vec![Some(1)])]);
        assert_eq!(right_out.pages, [(32, vec![Some(2)]), (32, vec![Some(2)])]);
        assert_eq!(
            (
                left_host.stats().allocations,
                right_host.stats().allocations
            ),
            (1, 2)
        );
        assert_eq!(
            (left_host.stats().live_bytes, right_host.stats().live_bytes),
            (0, 0)
        );
        if tracing {
            assert_eq!((left_trace.pipe_calls, right_trace.pipe_calls), (1, 2));
        }
    }
}

#[test]
fn only_a_real_page_invokes_the_bound_locate_pipe() {
    let host = TestHost::new(1024);
    let mut caller = Caller::default();
    let ptr = (&mut caller as *mut Caller).cast();
    let mut trace = Trace::default();
    let mut empty = fragment(&host, true, 0xff);
    assert_eq!(empty.step(None, ptr, receive, Some(&mut trace)).unwrap(), 1);
    assert_eq!((trace.pipe_calls, trace.sink_pages), (0, 0));
    assert!(caller.pages.is_empty());
    assert_eq!(host.stats().allocations, 0);

    let mut nonempty = fragment(&host, true, 0xff);
    let page = LocatePage::borrowed(&[0xff, 0], &[2], &[0], 1, false);
    assert_eq!(
        nonempty
            .step(Some(&page), ptr, receive, Some(&mut trace))
            .unwrap(),
        0
    );
    assert_eq!((trace.pipe_calls, trace.sink_pages), (1, 1));
    assert_eq!(caller.pages, [(1, vec![Some(1)])]);
    assert_eq!(
        nonempty.step(None, ptr, receive, Some(&mut trace)).unwrap(),
        1
    );
    assert_eq!((trace.pipe_calls, trace.sink_pages), (1, 1));
    assert_eq!(host.stats().live_bytes, 0);
}

#[test]
fn every_failed_locate_call_leaves_its_reason() {
    unsafe extern "C" fn keep(_: *mut c_void) {}
    let unowned = NativeLiteral {
        data: ptr::null(),
        size: 0,
        owner: ptr::null_mut(),
        drop_owner: keep,
    };
    let unbound = unsafe { flash_locate_bind(unowned, 63, FlashMemory::refusing(), false) };
    assert!(unbound.is_null());
    assert_failed("invalid native binding");

    let host = TestHost::new(1024);
    let handle = Box::into_raw(Box::new(fragment(&host, false, 0xff)));
    let mut caller = Caller::default();
    let out = (&mut caller as *mut Caller).cast();
    let next = || unsafe { flash_locate_next(handle, ptr::null(), out, receive, ptr::null_mut()) };
    crate::failure::take();
    assert_eq!(next(), 1);
    assert_eq!(take_through_abi(), None);
    assert_eq!(next(), 2);
    assert_failed("LOCATE fragment already finished");
    unsafe { flash_locate_drop(handle) };

    let missing =
        unsafe { flash_locate_next(ptr::null_mut(), ptr::null(), out, receive, ptr::null_mut()) };
    assert_eq!(missing, 2);
    assert_failed("LOCATE next: missing fragment");
}

//! GROUP_CONCAT's declaration, and the host's report of a cut result.

use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, Ordering};

use tiforth_functions::aggregate::{CutReport, GroupConcat, GroupConcatArgument, GroupConcatKey};
use tiforth_types::SqlType;

use super::Error;
use crate::native_error::slice;
use crate::native_type;

/// What a GROUP_CONCAT has beside its arguments. The call's arguments are
/// the values to join, then the ORDER BY keys.
#[repr(C)]
pub struct ConcatCall {
    separator: *const u8,
    separator_len: usize,
    max_len: u64,
    distinct: bool,
    /// One direction for each ORDER BY key.
    descending: *const bool,
    order_width: usize,
    cut: HostCut,
}

/// The host's report of a result cut at `max_len`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct HostCut {
    state: *mut c_void,
    /// Another owner of `state`, for `release`.
    retain: unsafe extern "C" fn(*mut c_void) -> *mut c_void,
    /// Record the cut. False ends the statement with the host's error.
    report: unsafe extern "C" fn(*mut c_void) -> bool,
    release: unsafe extern "C" fn(*mut c_void),
}

/// The report of one call. It outlives the borrowed declaration.
struct CutOwner(HostCut);

// The host synchronizes `report` and keeps no thread affinity in the state.
unsafe impl Send for CutOwner {}
unsafe impl Sync for CutOwner {}

impl CutOwner {
    fn report(&self) -> bool {
        unsafe { (self.0.report)(self.0.state) }
    }
}

impl Drop for CutOwner {
    fn drop(&mut self) {
        unsafe { (self.0.release)(self.0.state) }
    }
}

impl HostCut {
    /// Go reports the first cut of a call and ignores the rest.
    unsafe fn report_once(self) -> CutReport {
        let owner = CutOwner(HostCut {
            state: unsafe { (self.retain)(self.state) },
            ..self
        });
        let reported = AtomicBool::new(false);
        CutReport::new(move || {
            if reported.swap(true, Ordering::Relaxed) || owner.report() {
                return Ok(());
            }
            Err(arrow_schema::ArrowError::ComputeError(
                "a GROUP_CONCAT result was cut".into(),
            ))
        })
    }
}

impl ConcatCall {
    pub(super) unsafe fn resolve(
        &self,
        arguments: &[usize],
        input: &[native_type::FieldType],
        result: SqlType,
    ) -> Result<GroupConcat, Error> {
        let descending = unsafe { slice(self.descending, self.order_width)? };
        let (values, keys) = arguments
            .len()
            .checked_sub(descending.len())
            .and_then(|values| arguments.split_at_checked(values))
            .ok_or(Error::InvalidInput("invalid GROUP_CONCAT arguments"))?;
        // TiFlash gives a NULL literal its own type, whatever TiDB declared.
        let null = |slot: usize| input.get(slot).is_some_and(|field| field.tp == 6);
        Ok(GroupConcat {
            arguments: values
                .iter()
                .map(|&slot| {
                    if null(slot) {
                        GroupConcatArgument::Constant(None)
                    } else {
                        GroupConcatArgument::Column(slot)
                    }
                })
                .collect(),
            separator: unsafe { slice(self.separator, self.separator_len)? }.to_vec(),
            result,
            max_len: self.max_len,
            distinct: self.distinct,
            order_by: keys
                .iter()
                .zip(descending)
                .filter(|&(&slot, _)| !null(slot))
                .map(|(&slot, &descending)| GroupConcatKey { slot, descending })
                .collect(),
            on_cut: unsafe { self.cut.report_once() },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrays::{self, testing};
    use crate::count::*;
    use crate::failure::tests::take_through_abi;
    use std::sync::atomic::AtomicUsize;

    const fn field(tp: i32, flags: i32, collate: i32) -> native_type::FieldType {
        native_type::FieldType {
            tp,
            flags,
            width: -1,
            decimal: -1,
            collate,
            array: 0,
        }
    }

    /// The host side of a report: how often it was called and released.
    #[derive(Default)]
    struct Reports {
        cuts: AtomicUsize,
        owners: AtomicUsize,
        fails: bool,
    }

    impl Reports {
        fn cut(&self) -> HostCut {
            unsafe extern "C" fn retain(state: *mut c_void) -> *mut c_void {
                let reports = unsafe { &*state.cast::<Reports>() };
                reports.owners.fetch_add(1, Ordering::Relaxed);
                state
            }
            unsafe extern "C" fn report(state: *mut c_void) -> bool {
                let reports = unsafe { &*state.cast::<Reports>() };
                reports.cuts.fetch_add(1, Ordering::Relaxed);
                !reports.fails
            }
            unsafe extern "C" fn release(state: *mut c_void) {
                let reports = unsafe { &*state.cast::<Reports>() };
                reports.owners.fetch_sub(1, Ordering::Relaxed);
            }
            HostCut {
                state: std::ptr::from_ref(self).cast_mut().cast(),
                retain,
                report,
                release,
            }
        }
    }

    /// GROUP_CONCAT([DISTINCT] value, NULL literal's slot when `null`
    /// ORDER BY order DESC, NULL SEPARATOR '-') over keys 1, 1, 1, 2, 2, 2.
    fn run(
        reports: &Reports,
        max_len: u64,
        distinct: bool,
        null: bool,
    ) -> Result<Vec<Option<String>>, String> {
        let keys = [1, 1, 1, 2, 2, 2];
        let text = b"aabbaacdef";
        let offsets = [0, 2, 4, 6, 7, 8, 10];
        let order = [1, 3, 2, 5, 4, 6];
        let columns = [
            testing::bigints(&keys, None),
            testing::strings(text, &offsets, Some(&[0, 0, 0, 0, 1, 0])),
            testing::bigints(&order, None),
            testing::strings(&[], &[], None),
        ];
        let input = [
            field(8, 1, 63),
            field(15, 0, -46),
            field(8, 1, 63),
            field(6, 0, 63),
        ];
        let descending = [true, false];
        let concat = ConcatCall {
            separator: b"-".as_ptr(),
            separator_len: 1,
            max_len,
            distinct,
            descending: descending.as_ptr(),
            order_width: descending.len(),
            cut: reports.cut(),
        };
        let mut arguments = vec![1, 2, 3];
        if null {
            arguments.insert(1, 3);
        }
        let calls = [CountCall {
            kind: 12,
            arguments: arguments.as_ptr(),
            width: arguments.len(),
            output_type: field(0xfc, 0, -46),
            concat: &concat,
        }];
        let zone = CountZone(CivilTimeZone::UTC);
        let plan = unsafe {
            bind_count(
                CountBinding {
                    input: &input,
                    groups: &[0],
                    output_groups: &[],
                    calls: &calls,
                    page_rows: NonZeroUsize::new(8).unwrap(),
                    zone: Some(&zone),
                    final_agg: true,
                },
                0,
            )
        }
        .unwrap();
        assert_eq!(reports.owners.load(Ordering::Relaxed), 1);
        unsafe extern "C" fn running(_: *mut c_void) -> bool {
            false
        }
        let (input, operator, _) = plan
            .open(
                FlashCountHost::granting(),
                running,
                NonZeroUsize::MIN,
                NonZeroUsize::MIN,
            )
            .unwrap();
        let CountOperator::Breaker(sink) = operator else {
            panic!("a resident aggregate is a breaker");
        };
        let terminals = Arc::new(Terminals::new(1, 1));
        let stage = Stage::new(sink, terminals.clone()).unwrap();
        let mut fragment = Fragment::new(0, input, terminals, stage);
        let page = testing::page(&columns, keys.len());
        let batch = fragment.input.import(NonNull::from(&page)).unwrap();
        // The cut that decides a group's text can come with its rows.
        let taken = fragment.offer(Some(batch)).map_err(|e| format!("{e:?}"))?;
        assert_eq!(taken, 0);
        let sealed = scheduled_count_seal(&mut fragment);
        let merged = if sealed == 0 {
            scheduled_count_merge(&mut fragment)
        } else {
            sealed
        };
        let mut output = Page {
            columns: std::ptr::null(),
            width: 0,
            rows: 0,
            handle: std::ptr::null_mut(),
            eof_after: false,
            boundary: std::ptr::null_mut(),
        };
        let status = if merged == 0 {
            unsafe { scheduled_count_read(&mut fragment, &mut output) }
        } else {
            merged
        };
        if status != 0 {
            return Err(take_through_abi().expect("a failed read has a reason"));
        }
        let page = unsafe { Box::from_raw(output.handle.cast::<OutputPage>()) };
        let values = page.batch.column(0);
        let values = values
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .unwrap();
        assert_eq!(arrays::output(page.batch.column(0)).unwrap().kind, 4);
        let mut values: Vec<_> = values
            .iter()
            .map(|value| value.map(|value| String::from_utf8(value.to_vec()).unwrap()))
            .collect();
        values.sort();
        Ok(values)
    }

    fn texts<const N: usize>(values: [&str; N]) -> Vec<Option<String>> {
        values.map(|value| Some(value.to_owned())).to_vec()
    }

    #[test]
    fn values_join_in_order_with_their_separator() {
        let reports = Reports::default();
        assert_eq!(
            run(&reports, 1024, false, false).unwrap(),
            texts(["bb-aa-aa", "ef-c"])
        );
        assert_eq!(
            run(&reports, 1024, true, false).unwrap(),
            texts(["bb-aa", "ef-c"])
        );
        // A NULL literal among the values makes every row NULL.
        assert_eq!(run(&reports, 1024, false, true).unwrap(), [None, None]);
        assert_eq!(reports.cuts.load(Ordering::Relaxed), 0);
        assert_eq!(reports.owners.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn the_host_hears_of_the_first_cut_only() {
        // Both groups are cut at three bytes, and Go reports a call once.
        let reports = Reports::default();
        assert_eq!(
            run(&reports, 3, false, false).unwrap(),
            texts(["bb-", "ef-"])
        );
        assert_eq!(reports.cuts.load(Ordering::Relaxed), 1);
        assert_eq!(reports.owners.load(Ordering::Relaxed), 0);

        let reports = Reports {
            fails: true,
            ..Reports::default()
        };
        let reason = run(&reports, 3, false, false).expect_err("the host refused the cut");
        assert!(reason.contains("a GROUP_CONCAT result was cut"), "{reason}");
        assert_eq!(reports.cuts.load(Ordering::Relaxed), 1);
        assert_eq!(reports.owners.load(Ordering::Relaxed), 0);
    }
}

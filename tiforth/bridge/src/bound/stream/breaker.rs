//! A TopN or a Sort between two segments of a run.
use super::*;
use broken_pipeline::TaskGroup;
use std::{num::NonZeroUsize, sync::OnceLock};

/// One execution of the operator, which some or all lanes feed.
pub(super) struct Execution {
    sink: SharedSinkOp<TiForthTypes>,
    /// What each lane, and after them the last one, does with its rows once it
    /// has all of them.
    finish: Option<TaskGroup<TiForthTypes>>,
    /// The lanes that feed it.
    tasks: usize,
    /// Those that have not finished yet.
    feeding: AtomicUsize,
    /// The ordered rows. It has one task.
    source: OnceLock<SharedSourceOp<TiForthTypes>>,
}

impl Execution {
    fn new(sink: SharedSinkOp<TiForthTypes>, tasks: usize) -> Result<Self, Failure> {
        let mut groups = sink.frontend();
        let finish = groups.pop();
        if !groups.is_empty() || finish.as_ref().is_some_and(|one| one.num_tasks() != tasks) {
            return Err(Failure::protocol("unexpected tasks of a TiFlash order"));
        }
        Ok(Self {
            sink,
            finish,
            tasks,
            feeding: AtomicUsize::new(tasks),
            source: OnceLock::new(),
        })
    }

    /// The executions of `planned` over pages of `input`: one for each lane, or
    /// one that all `lanes` feed. `one_lane` says that only one lane, whichever
    /// it is, has rows at all.
    pub(super) fn start(
        planned: PlannedOrder<'_>,
        input: SchemaRef,
        memory: &HostMemory,
        lanes: &[Arc<Lane>],
        one_lane: bool,
    ) -> Result<Box<[Self]>, Failure> {
        let (executions, tasks) = match (one_lane, planned.order.per_lane) {
            (true, _) => (1, 1),
            (false, true) => (lanes.len(), 1),
            (false, false) => (1, lanes.len()),
        };
        let feeding =
            NonZeroUsize::new(tasks).ok_or_else(|| Failure::protocol("no TiFlash lanes"))?;
        let operator = planned
            .operator(input, feeding)
            .map_err(Failure::transport)?;
        lanes[..executions]
            .iter()
            .map(|lane| {
                let sink = on_lane(lane, || operator.sink(memory.clone()));
                Self::new(sink.map_err(Failure::transport)?, tasks)
            })
            .collect()
    }
}

/// What a lane does after a step of [`Breaker::finish`].
pub(super) enum Next {
    /// It has more to finish.
    Finish,
    /// It hands on the ordered rows, in the next segment.
    HandOn,
    /// Another lane hands on its rows.
    End,
}

/// The sink of the segment below it, and the source of the one above.
pub(super) struct Breaker {
    /// Its position in the fragment, counted from the source.
    pub member: usize,
    pub executions: Box<[Execution]>,
    pub end: Arc<End>,
    pub limits: Arc<[PlacedLimit]>,
}

impl Breaker {
    /// The execution that `lane` feeds, and the lane's task there.
    fn place(&self, lane: usize) -> Result<(&Execution, usize), ArrowError> {
        match &*self.executions {
            [one] if one.tasks == 1 => Some((one, 0)),
            [shared] => Some((shared, lane)),
            each => each.get(lane).map(|own| (own, 0)),
        }
        .ok_or_else(|| invalid(format!("invalid TiFlash order task {lane}")))
    }

    /// Whether a LIMIT above has all its rows, so that no further row counts.
    pub(super) fn beyond_limit(&self) -> bool {
        last_satisfied(&self.limits).is_some_and(|limit| limit > self.member)
    }

    /// One step of `lane` after its last row. The last lane of an execution
    /// makes the source of the ordered rows, which takes their memory over.
    pub(super) fn finish(&self, ctx: &Ctx, lane: usize) -> Result<Next, ArrowError> {
        let since = Instant::now();
        let (execution, task) = self.place(lane)?;
        let next = execution.finish(ctx, task);
        let call = PipeCall::of_rows(self.member, since, 0);
        self.end.lane(lane)?.report(call);
        next
    }
}

impl Execution {
    fn finish(&self, ctx: &Ctx, task: usize) -> Result<Next, ArrowError> {
        if let Some(group) = &self.finish
            && !finished(group.task().run(ctx, task)?)?
        {
            return Ok(Next::Finish);
        }
        if self.feeding.fetch_sub(1, Ordering::AcqRel) != 1 {
            return Ok(Next::End);
        }
        if let Some(publish) = self.finish.as_ref().and_then(TaskGroup::continuation) {
            while !finished(publish.run(ctx)?)? {}
        }
        let source = self
            .sink
            .implicit_source()
            .filter(|source| source.frontend().is_empty())
            .ok_or_else(|| invalid("a TiFlash order without a source to read at once"))?;
        self.source
            .set(source)
            .map_err(|_| invalid("a TiFlash order finished twice"))?;
        Ok(Next::HandOn)
    }
}

fn finished(status: TaskStatus) -> Result<bool, ArrowError> {
    match status {
        TaskStatus::Finished => Ok(true),
        TaskStatus::Continue => Ok(false),
        status => Err(invalid(format!("unexpected end of a TiFlash order: {status}"))),
    }
}

impl SinkOperator<TiForthTypes> for Breaker {
    fn name(&self) -> &str {
        "TiFlash order input"
    }

    fn sink(&self, ctx: &Ctx, task: usize, input: Option<Batch>) -> Step {
        let since = Instant::now();
        let lane = self.end.lane(task)?;
        let (execution, task) = self.place(task)?;
        let out = execution.sink.sink(ctx, task, input);
        lane.report(PipeCall::new(self.member, since, &out));
        lane.written.store(true, Ordering::Relaxed);
        out
    }
}

impl SourceOperator<TiForthTypes> for Breaker {
    fn name(&self) -> &str {
        "TiFlash ordered rows"
    }

    fn source(&self, ctx: &Ctx, task: usize) -> Step {
        if self.beyond_limit() {
            return Ok(OpOutput::Finished(None));
        }
        let since = Instant::now();
        let lane = self.end.lane(task)?;
        let source = self
            .place(task)?
            .0
            .source
            .get()
            .ok_or_else(|| invalid("a TiFlash order read ahead of its last row"))?;
        let out = source.source(ctx, 0);
        lane.report(PipeCall::new(self.member, since, &out));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        arrays::testing::bigints,
        bound::{
            order::{self, Key, Order},
            plan::tests::{bigint, plus_one},
        },
    };
    use testing::{Host, Numbers};

    /// What the host received of one lane.
    #[derive(Default)]
    struct Received {
        /// Of each page, the numbers of the host's column.
        pages: Vec<Numbers>,
        calls: Vec<(usize, usize)>,
    }

    impl Received {
        fn lane(&mut self, memory: FlashMemory) -> HostLane {
            unsafe extern "C" fn write(
                state: *mut c_void,
                _: *const arrays::Output,
                _: usize,
                rows: usize,
                sources: *const Rows,
            ) -> i32 {
                let page = unsafe { testing::numbers(&*sources) };
                assert_eq!(page.len(), rows);
                unsafe { &mut *state.cast::<Received>() }.pages.push(page);
                0
            }
            unsafe extern "C" fn called(state: *mut c_void, call: PipeCall) {
                let received = unsafe { &mut *state.cast::<Received>() };
                received.calls.push((call.member, call.rows));
            }
            HostLane {
                memory,
                sink: Sink {
                    state: std::ptr::from_mut(self).cast(),
                    write,
                    pipe: called,
                    ..Sink::DETACHED
                },
            }
        }
    }

    /// Orders by the first column, on pages of two rows.
    fn order(limit: Option<u64>, per_lane: bool, descending: bool) -> Order {
        let key = Key::host(bigint(0), descending);
        unsafe { order::bind(&[key], limit, per_lane, 2) }.unwrap()
    }

    /// `order` in a fragment whose page is the key.
    fn member(order: &Order, carried: &'static [usize]) -> Member<'_> {
        Member::Order(PlannedOrder {
            order,
            keys: &[0],
            carried,
        })
    }

    /// The host keeps one column and asks for nothing else.
    fn start<const LANES: usize>(
        host: &Host,
        members: &[Member<'_>],
        received: &mut [Received; LANES],
    ) -> Run {
        let lanes = received
            .iter_mut()
            .map(|lane| lane.lane(FlashMemory::system()))
            .collect();
        Run::start_fragment(members, 1, &[], host.sources(false), lanes).unwrap()
    }

    /// Offer a block of `keys`, of which the host keeps a column with ten times
    /// the key.
    fn offer(
        run: &Run,
        host: &Host,
        lane: usize,
        keys: &'static [i64],
    ) -> Result<PushStatus, Failure> {
        let columns = [bigints(keys, None)];
        let page = arrays::testing::page(&columns, keys.len());
        let kept = keys.iter().map(|key| Some(10 * key)).collect();
        run.offer(lane, Some((page, host.page(run.sources(), kept))))
    }

    fn take(run: &Run, host: &Host, lane: usize, keys: &'static [i64]) {
        assert_eq!(offer(run, host, lane, keys).unwrap(), PushStatus::Complete);
    }

    fn numbers(pages: &[&[i64]]) -> Vec<Numbers> {
        pages
            .iter()
            .map(|page| page.iter().copied().map(Some).collect())
            .collect()
    }

    /// One lane hands on the rows of all, in one order. It is the lane that
    /// ends last, also if it had no rows of its own.
    #[test]
    fn the_last_lane_hands_on_the_rows_of_all() {
        for (limit, expected) in [
            (None, &[&[90, 70][..], &[50, 30], &[10]][..]),
            (Some(3), &[&[90, 70], &[50]]),
            (Some(0), &[]),
        ] {
            let order = order(limit, false, true);
            for last in 0..3 {
                let host = Host::default();
                let mut received: [Received; 3] = Default::default();
                let run = start(&host, &[member(&order, &[])], &mut received);
                take(&run, &host, 0, &[1, 9]);
                take(&run, &host, 1, &[7, 5]);
                take(&run, &host, 0, &[3]);
                for lane in (0..3).filter(|&lane| lane != last).chain([last]) {
                    run.offer_all_pages(lane, None).unwrap();
                }
                drop(run);
                for (lane, received) in received.iter().enumerate() {
                    let pages = if lane == last { expected } else { &[] };
                    assert_eq!(received.pages, numbers(pages), "{limit:?}, {last}, {lane}");
                }
                assert_eq!(host.held(), 0);
            }
        }
    }

    /// The host looks at the time and at a cancellation between two calls, so
    /// a lane gives its thread back after each step of its work.
    #[test]
    fn a_lane_finishes_in_steps() {
        let order = order(None, false, false);
        let host = Host::default();
        let mut received: [Received; 2] = Default::default();
        let run = start(&host, &[member(&order, &[])], &mut received);
        take(&run, &host, 0, &[3, 1]);
        take(&run, &host, 1, &[2]);
        // The end of the input, then the lane's own rows.
        assert_eq!(run.offer(0, None).unwrap(), PushStatus::More);
        assert_eq!(run.resume(0).unwrap(), PushStatus::Complete);
        // The last lane also takes over the rows of the other, and then hands
        // on one page in each call.
        assert_eq!(run.offer(1, None).unwrap(), PushStatus::More);
        for _ in 0..3 {
            assert_eq!(run.resume(1).unwrap(), PushStatus::More);
        }
        assert_eq!(run.resume(1).unwrap(), PushStatus::Complete);
        drop(run);
        assert!(received[0].pages.is_empty());
        assert_eq!(received[1].pages, numbers(&[&[10, 20], &[30]]));
        assert_eq!(received[0].calls, [(0, 0); 2]);
        assert_eq!(received[1].calls, [(0, 0), (0, 0), (0, 2), (0, 1), (0, 0)]);
    }

    /// Each lane orders its own rows. A LIMIT above counts them over all lanes,
    /// and a lane that comes after its last row does not sort.
    #[test]
    fn a_satisfied_limit_ends_the_order_below_it() {
        let order = order(None, true, false);
        let host = Host::default();
        let mut received: [Received; 3] = Default::default();
        let members = [member(&order, &[]), Member::Limit(4)];
        let run = start(&host, &members, &mut received);
        take(&run, &host, 0, &[4, 1, 2]);
        take(&run, &host, 1, &[8, 6, 7]);
        take(&run, &host, 2, &[5]);
        run.offer_all_pages(0, None).unwrap();
        assert!(!run.limit_satisfied());
        run.offer_all_pages(1, None).unwrap();
        assert!(run.limit_satisfied());
        assert_eq!(run.offer(2, None).unwrap(), PushStatus::Complete);
        drop(run);
        assert_eq!(received[0].pages, numbers(&[&[10, 20], &[40]]));
        assert_eq!(received[1].pages, numbers(&[&[60]]));
        assert!(received[2].pages.is_empty());
        assert_eq!(received[2].calls, [(0, 0)]);
        assert_eq!(host.held(), 0);
    }

    /// The rows that a LIMIT passed are ordered, whoever had them.
    #[test]
    fn a_limit_below_an_order_ends_the_input() {
        let order = order(None, false, false);
        let host = Host::default();
        let mut received: [Received; 2] = Default::default();
        let members = [Member::Limit(4), member(&order, &[])];
        let run = start(&host, &members, &mut received);
        take(&run, &host, 0, &[5, 1, 9]);
        take(&run, &host, 1, &[2, 7]);
        assert!(run.limit_satisfied());
        run.offer_all_pages(1, None).unwrap();
        run.offer_all_pages(0, None).unwrap();
        drop(run);
        assert_eq!(received[0].pages, numbers(&[&[10, 20], &[50, 90]]));
    }

    /// Above an order over all lanes, one lane does the rest.
    #[test]
    fn an_order_takes_the_rows_of_another() {
        let first = order(Some(3), false, false);
        let second = order(None, true, true);
        let host = Host::default();
        let mut received: [Received; 2] = Default::default();
        let members = [member(&first, &[0]), member(&second, &[])];
        let run = start(&host, &members, &mut received);
        take(&run, &host, 0, &[5, 1]);
        take(&run, &host, 1, &[4, 2]);
        run.offer_all_pages(0, None).unwrap();
        run.offer_all_pages(1, None).unwrap();
        drop(run);
        assert!(received[0].pages.is_empty());
        assert_eq!(received[1].pages, numbers(&[&[40, 20], &[10]]));
        assert_eq!(host.held(), 0);
    }

    /// The key is a result of the member below. The one above computes on the
    /// ordered rows and leaves through a LIMIT.
    #[test]
    fn expressions_below_and_above_an_order() {
        let plan = plus_one();
        let expression = Member::Expression(PlannedPipe::over_whole_page(&plan));
        for (limit, expected) in [(None, 2), (Some(3), 2), (Some(2), 1)] {
            let key = Key::computed(bigint(0), &plan, 0, false);
            let order = unsafe { order::bind(&[key], limit, false, 2) }.unwrap();
            let members = [
                expression,
                member(&order, &[0]),
                expression,
                Member::Limit(3),
            ];
            let values = [30, 10, 20, 40];
            let columns = [bigints(&values, None)];
            let (written, _, failure) = execute_fragment_written(&members, &columns, 4);
            assert!(failure.is_none(), "{failure:?}");
            let pages = [&[12, 22][..], &[32]].map(|page| {
                let values = page.iter().map(|&value| arrow_buffer::i256::from_i128(value));
                (0, values.map(Some).collect())
            });
            assert_eq!(written, pages[..expected]);
        }
    }

    /// A row that fails below an order fails its block, since no row leaves
    /// ahead of it, and ends the lanes in every segment.
    #[test]
    fn a_failure_ends_the_lanes_that_hand_on() {
        let plan = plus_one();
        let order = order(None, true, false);
        let host = Host::default();
        let mut received: [Received; 2] = Default::default();
        let expression = Member::Expression(PlannedPipe::over_whole_page(&plan));
        let run = start(&host, &[expression, member(&order, &[])], &mut received);
        take(&run, &host, 0, &[3, 1, 2]);
        assert_eq!(run.offer(0, None).unwrap(), PushStatus::More);
        for _ in 0..2 {
            assert_eq!(run.resume(0).unwrap(), PushStatus::More);
        }
        let columns = [bigints(&[1, i64::MAX], None)];
        let page = arrays::testing::page(&columns, 2);
        let kept = host.page(run.sources(), vec![Some(0); 2]);
        assert!(run.offer(1, Some((page, kept))).is_err());
        assert_eq!(run.resume(0).unwrap(), PushStatus::Cancelled);
        drop(run);
        assert_eq!(received[0].pages, numbers(&[&[10, 20]]));
        assert!(received[1].pages.is_empty());
        assert_eq!(host.held(), 0);
    }

    /// The rows of a lane that has ended stay charged to it until the last lane
    /// has handed them on. A lane without memory for its own state does not
    /// start.
    #[test]
    fn the_memory_of_a_lane_is_charged_to_it() {
        let order = order(None, false, false);
        let host = Host::default();
        let mut received: [Received; 2] = Default::default();
        let live: [Arc<AtomicUsize>; 2] = Default::default();
        let held = || live.each_ref().map(|live| live.load(Ordering::Relaxed));
        let lanes = received
            .iter_mut()
            .zip(&live)
            .map(|(lane, live)| lane.lane(FlashMemory::metered(live)))
            .collect();
        let members = [member(&order, &[])];
        let run = Run::start_fragment(&members, 1, &[], host.sources(false), lanes).unwrap();
        take(&run, &host, 1, &[3, 1, 2]);
        let taken = held()[1];
        assert!(taken > 0);
        run.offer_all_pages(1, None).unwrap();
        assert!(held()[1] > 0);
        run.offer_all_pages(0, None).unwrap();
        drop(run);
        assert_eq!(held(), [0, 0]);
        assert_eq!(received[0].pages, numbers(&[&[10, 20], &[30]]));

        let refused = vec![received[0].lane(FlashMemory::refusing())];
        let run = Run::start_fragment(&members, 1, &[], host.sources(false), refused);
        assert!(run.is_err());
        assert_eq!(host.held(), 0);
    }
}

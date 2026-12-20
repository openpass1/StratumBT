use super::*;

#[test]
fn switching_between_caps_cannot_issue_a_new_block_each_time() {
    let limits = Arc::new(Limits::default());
    let a = State::new(Scope::Loopback, limits.clone(), u64::from(BLOCK_SIZE));
    let b = State::new(Scope::Loopback, limits.clone(), u64::from(BLOCK_SIZE));
    limits.record_reservations();
    for i in 0..100 {
        limits.set(NonZeroU32::new((16 + i % 2) * 1024), None);
        let state = if i % 2 == 0 { &a } else { &b };
        state.try_reserve_request(BLOCK_SIZE);
    }
    let [grants, _] = limits.take_reservations();
    let elapsed = grants.last().unwrap().0 - grants[0].0;
    println!("100 cap changes, blocks admitted={}", grants.len());
    let bytes_after_first = (grants.len() - 1) as u64 * u64::from(BLOCK_SIZE);
    assert!(u128::from(bytes_after_first) * 1_000_000_000 <= elapsed.as_nanos() * 17 * 1024);
}

fn charged(bytes: u32, rate: u32) -> (Budget, Instant) {
    let mut budget = Budget::default();
    budget.set(NonZeroU32::new(rate), Instant::now());
    budget.charge(bytes);
    let start = budget.debt.as_ref().unwrap().since;
    (budget, start)
}

#[test]
fn only_the_unpaid_part_of_a_block_changes_speed() {
    let (mut budget, start) = charged(BLOCK_SIZE, BLOCK_SIZE);
    let after = |us| start + Duration::from_micros(us);
    assert_eq!(budget.deadline(), Some(after(1_000_000)));
    // 4 KiB paid in 250 ms, 12 KiB left at 64 KiB/s.
    budget.set(NonZeroU32::new(64 * 1024), after(250_000));
    assert_eq!(budget.deadline(), Some(after(437_500)));
    // Another 8 KiB paid in 125 ms. Only 4 KiB remain.
    budget.set(NonZeroU32::new(16 * 1024), after(375_000));
    assert_eq!(budget.deadline(), Some(after(625_000)));
    budget.set(NonZeroU32::new(16 * 1024), after(400_000));
    assert_eq!(budget.deadline(), Some(after(625_000)));
    budget.set(NonZeroU32::new(1), after(625_000));
    assert_eq!(budget.deadline(), None);
}

#[test]
fn repeated_rate_changes_do_not_accumulate_rounding_error() {
    let (mut budget, start) = charged(BLOCK_SIZE, BLOCK_SIZE);
    // Switch between the lowest and highest download settings. The fast
    // deadline rounds up, but each change must use the original balance.
    for _ in 0..1000 {
        budget.set(NonZeroU32::new(4_194_303 * 1024), start);
        assert_eq!(budget.deadline(), Some(start + Duration::from_nanos(3815)));
        budget.set(NonZeroU32::new(BLOCK_SIZE), start);
        assert_eq!(budget.deadline(), Some(start + Duration::from_secs(1)));
    }
}

#[test]
fn unlimited_clears_a_partial_block_and_cannot_leave_a_stale_deadline() {
    let (mut budget, start) = charged(37, 10);
    let now = start + Duration::from_millis(300);
    budget.set(None, now);
    assert!(budget.wait().is_zero());
    budget.charge(BLOCK_SIZE);
    budget.set(NonZeroU32::new(1), now);
    assert_eq!(budget.deadline(), None);
}

#[test]
fn a_large_change_after_idle_cannot_resurrect_an_old_charge() {
    let (mut budget, start) = charged(BLOCK_SIZE, u32::MAX);
    budget.set(NonZeroU32::new(1), start + Duration::from_secs(3600));
    assert_eq!(budget.deadline(), None);
}

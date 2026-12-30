use std::{
    cmp::{max, min, Ordering},
    hash::{Hash, Hasher},
    ops::{Bound, RangeBounds},
};

use bytes::Bytes;
use serde::{ser::SerializeStruct, Serialize, Serializer};

use crate::bytes_range::is_next_key;

#[derive(Debug, Eq)]
pub(crate) struct StartBound<T: Ord> {
    inner: Bound<T>,
}

impl<T: Ord + Clone> Clone for StartBound<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: Ord + Clone> StartBound<&T> {
    pub(crate) fn cloned(&self) -> StartBound<T> {
        StartBound {
            inner: self.inner.cloned(),
        }
    }
}

impl<T: Ord + Serialize> Serialize for StartBound<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.inner.serialize(serializer)
    }
}

impl<T: Ord + Hash> Hash for StartBound<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.hash(state)
    }
}

impl<T: Ord> From<Bound<T>> for StartBound<T> {
    fn from(bound: Bound<T>) -> Self {
        Self { inner: bound }
    }
}

impl<T: Ord> From<StartBound<T>> for Bound<T> {
    fn from(bound: StartBound<T>) -> Self {
        bound.inner
    }
}

impl<T: Ord> PartialEq for StartBound<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T: Ord> PartialOrd for StartBound<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: Ord> Ord for StartBound<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_bound(&self.inner, &other.inner, true)
    }
}

#[derive(Debug, Eq)]
pub(crate) struct EndBound<T: Ord> {
    inner: Bound<T>,
}

impl<T: Ord + Clone> Clone for EndBound<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: Ord + Clone> EndBound<&T> {
    pub(crate) fn cloned(&self) -> EndBound<T> {
        EndBound {
            inner: self.inner.cloned(),
        }
    }
}

impl<T: Ord + Serialize> Serialize for EndBound<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.inner.serialize(serializer)
    }
}

impl<T: Ord + Hash> Hash for EndBound<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.hash(state)
    }
}

impl<T: Ord> From<Bound<T>> for EndBound<T> {
    fn from(bound: Bound<T>) -> Self {
        Self { inner: bound }
    }
}

impl<T: Ord> From<EndBound<T>> for Bound<T> {
    fn from(bound: EndBound<T>) -> Self {
        bound.inner
    }
}

impl<T: Ord> PartialEq for EndBound<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T: Ord> PartialOrd for EndBound<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: Ord> Ord for EndBound<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_bound(&self.inner, &other.inner, false)
    }
}

fn cmp_bound<T: Ord>(a: &Bound<T>, b: &Bound<T>, start: bool) -> Ordering {
    match (a, b) {
        (Bound::Included(a), Bound::Included(b)) | (Bound::Excluded(a), Bound::Excluded(b)) => {
            a.cmp(b)
        }
        (Bound::Included(a), Bound::Excluded(b)) => match a.cmp(b) {
            Ordering::Equal => {
                if start {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            other => other,
        },
        (Bound::Excluded(a), Bound::Included(b)) => match a.cmp(b) {
            Ordering::Equal => {
                if start {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            other => other,
        },
        (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
        (Bound::Unbounded, _) => {
            if start {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, Bound::Unbounded) => {
            if start {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
    }
}

/// A key type for [`ComparableRange`]. `Ord` cannot show that no key lies between
/// two keys, so each key type supplies that rule.
pub(crate) trait RangeKey: Ord {
    /// Whether `self` is the smallest key greater than `prev`.
    fn is_next_key_after(&self, prev: &Self) -> bool;
}

impl RangeKey for Bytes {
    fn is_next_key_after(&self, prev: &Self) -> bool {
        is_next_key(prev, self)
    }
}

impl RangeKey for &[u8] {
    fn is_next_key_after(&self, prev: &Self) -> bool {
        is_next_key(prev, self)
    }
}

/// Whether the bounds are in order. They are not when the start key is after the end key, or when
/// the keys are equal and a bound is `Excluded`. Ordered bounds can still hold no key, see
/// [`bounds_non_empty`].
fn bounds_ordered<T: Ord>(start: &Bound<T>, end: &Bound<T>) -> bool {
    match (start, end) {
        (Bound::Included(a), Bound::Included(b)) => a <= b,
        (Bound::Included(a), Bound::Excluded(b)) => a < b,
        (Bound::Excluded(a), Bound::Excluded(b)) => a < b,
        (Bound::Excluded(a), Bound::Included(b)) => a < b,
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => true,
    }
}

fn bounds_non_empty<T: RangeKey>(start: &Bound<T>, end: &Bound<T>) -> bool {
    match (start, end) {
        // No key lies between `a` and the next key after it.
        (Bound::Excluded(a), Bound::Excluded(b)) if b.is_next_key_after(a) => false,
        _ => bounds_ordered(start, end),
    }
}

#[derive(Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct ComparableRange<T: Ord> {
    start: StartBound<T>,
    end: EndBound<T>,
}

impl<T: Ord> ComparableRange<T> {
    pub(crate) fn new(start: Bound<T>, end: Bound<T>) -> Self {
        Self {
            start: StartBound::from(start),
            end: EndBound::from(end),
        }
    }

    pub(crate) fn intersects(&self, other: &Self) -> bool
    where
        T: RangeKey,
    {
        let max_start = max(&self.start, &other.start);
        let min_end = min(&self.end, &other.end);
        bounds_non_empty(&max_start.inner, &min_end.inner)
    }

    pub(crate) fn is_ordered(&self) -> bool {
        bounds_ordered(&self.start.inner, &self.end.inner)
    }

    pub(crate) fn non_empty(&self) -> bool
    where
        T: RangeKey,
    {
        bounds_non_empty(&self.start.inner, &self.end.inner)
    }

    pub(crate) fn comparable_start_bound(&self) -> StartBound<&T> {
        StartBound {
            inner: self.start_bound(),
        }
    }

    pub(crate) fn comparable_end_bound(&self) -> EndBound<&T> {
        EndBound {
            inner: self.end_bound(),
        }
    }
}

impl<T: Ord + Serialize> Serialize for ComparableRange<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut seq = serializer.serialize_struct("ComparableRange", 2)?;
        seq.serialize_field("start", &self.start)?;
        seq.serialize_field("end", &self.end)?;
        seq.end()
    }
}

impl<T: Ord + Hash> Hash for ComparableRange<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.start.hash(state);
        self.end.hash(state);
    }
}

impl<T: Ord + Clone> ComparableRange<T> {
    #[cfg(test)]
    pub(crate) fn from_range<R: RangeBounds<T>>(range: R) -> Self {
        Self::new(range.start_bound().cloned(), range.end_bound().cloned())
    }

    pub(crate) fn intersect(&self, other: &Self) -> Option<Self>
    where
        T: RangeKey,
    {
        let max_start = max(&self.start, &other.start);
        let min_end = min(&self.end, &other.end);
        bounds_non_empty(&max_start.inner, &min_end.inner).then(|| Self {
            start: max_start.clone(),
            end: min_end.clone(),
        })
    }
}

impl<T: Ord + Clone> Clone for ComparableRange<T> {
    fn clone(&self) -> Self {
        Self::new(self.start.inner.clone(), self.end.inner.clone())
    }
}

impl<T: Ord> RangeBounds<T> for ComparableRange<T> {
    fn start_bound(&self) -> Bound<&T> {
        self.start.inner.as_ref()
    }

    fn end_bound(&self) -> Bound<&T> {
        self.end.inner.as_ref()
    }
}

#[cfg(test)]
pub(crate) mod tests {

    use std::{
        cmp::Ordering,
        ops::{Bound, RangeBounds},
    };

    use rand::seq::SliceRandom;
    use rstest::rstest;

    use bytes::Bytes;

    use crate::comparable_range::{ComparableRange, EndBound, RangeKey, StartBound};

    impl RangeKey for u32 {
        fn is_next_key_after(&self, prev: &Self) -> bool {
            prev.checked_add(1) == Some(*self)
        }
    }

    impl RangeKey for i32 {
        fn is_next_key_after(&self, prev: &Self) -> bool {
            prev.checked_add(1) == Some(*self)
        }
    }

    struct TestCase(Bound<u32>, Bound<u32>, Ordering);

    #[rstest]
    #[case(TestCase(Bound::Included(1), Bound::Included(1), Ordering::Equal))]
    // [1, 100) vs. (1, 100) => (1 <= n < 100) vs. (1 < n < 100)
    #[case(TestCase(Bound::Included(1), Bound::Excluded(1), Ordering::Less))]
    // (1, 100) vs. [1, 100) =>  (1 < n < 100) vs. (1 <= n < 100)
    #[case(TestCase(Bound::Excluded(1), Bound::Included(1), Ordering::Greater))]
    // For start bound, unbounded represents -Inf
    #[case(TestCase(Bound::Unbounded, Bound::Included(1), Ordering::Less))]
    #[case(TestCase(Bound::Unbounded, Bound::Excluded(1), Ordering::Less))]
    #[case(TestCase(Bound::Included(1), Bound::Unbounded, Ordering::Greater))]
    #[case(TestCase(Bound::Excluded(1), Bound::Unbounded, Ordering::Greater))]
    fn test_start_bound_cmp(#[case] test_case: TestCase) {
        let lhs = StartBound::from(test_case.0);
        let rhs = StartBound::from(test_case.1);
        assert_eq!(lhs.cmp(&rhs), test_case.2);
    }

    #[rstest]
    #[case(TestCase(Bound::Included(100), Bound::Included(100), Ordering::Equal))]
    // (1, 100] vs. (1, 100) => (1 < n <= 100) vs. (1 < n < 100)
    #[case(TestCase(Bound::Included(100), Bound::Excluded(100), Ordering::Greater))]
    // (1, 100) vs. (1, 100] =>  (1 < n < 100) vs. (1 < n <= 100)
    #[case(TestCase(Bound::Excluded(100), Bound::Included(100), Ordering::Less))]
    // For end bound, unbounded represents +Inf
    #[case(TestCase(Bound::Unbounded, Bound::Included(1), Ordering::Greater))]
    #[case(TestCase(Bound::Unbounded, Bound::Excluded(1), Ordering::Greater))]
    #[case(TestCase(Bound::Included(1), Bound::Unbounded, Ordering::Less))]
    #[case(TestCase(Bound::Excluded(1), Bound::Unbounded, Ordering::Less))]
    fn test_end_bound_cmp(#[case] test_case: TestCase) {
        let lhs = EndBound::from(test_case.0);
        let rhs = EndBound::from(test_case.1);
        assert_eq!(lhs.cmp(&rhs), test_case.2);
    }

    #[test]
    fn test_range() {
        let ranges = vec![
            ComparableRange::from_range(..10),
            ComparableRange::from_range(..1000),
            ComparableRange::from_range(..),
            ComparableRange::from_range(1..5),
            ComparableRange::from_range(1..10),
            ComparableRange::from_range(1..),
            ComparableRange::from_range(2..3),
            ComparableRange::from_range(2..),
            ComparableRange::from_range(100..123),
        ];
        let mut shuffled_ranges = ranges.clone();
        // Shuffle the ranges to ensure the order is random
        shuffled_ranges.shuffle(&mut rand::rng());
        // Sort the ranges to ensure the order is deterministic
        shuffled_ranges.sort();

        assert_eq!(shuffled_ranges, ranges);
    }

    struct TwoRangeOperation<T: Ord + Clone> {
        first: ComparableRange<T>,
        second: ComparableRange<T>,
        result: Option<ComparableRange<T>>,
    }

    impl<T: Ord + Clone> TwoRangeOperation<T> {
        fn some<R1, R2, RI>(first: R1, second: R2, intersection: RI) -> Self
        where
            R1: RangeBounds<T>,
            R2: RangeBounds<T>,
            RI: RangeBounds<T>,
        {
            Self {
                first: ComparableRange::from_range(first),
                second: ComparableRange::from_range(second),
                result: Some(ComparableRange::from_range(intersection)),
            }
        }

        fn none<R1, R2>(first: R1, second: R2) -> Self
        where
            R1: RangeBounds<T>,
            R2: RangeBounds<T>,
        {
            Self {
                first: ComparableRange::from_range(first),
                second: ComparableRange::from_range(second),
                result: None,
            }
        }
    }

    #[rstest]
    #[case(TwoRangeOperation::some(0..10, 0..10, 0..10))]
    #[case(TwoRangeOperation::some(0..10, 1..10, 1..10))]
    #[case(TwoRangeOperation::some(0..10, 0..9, 0..9))]
    #[case(TwoRangeOperation::some(0..10, 0..=9, 0..=9))]
    #[case(TwoRangeOperation::some(..=1337, 10..15, 10..15))]
    #[case(TwoRangeOperation::none(0..10, 10..20))]
    #[allow(clippy::reversed_empty_ranges)]
    #[case(TwoRangeOperation::none(50..40, 10..60))]
    fn test_intersection(#[case] test_case: TwoRangeOperation<u32>) {
        for (first, second) in [
            (&test_case.first, &test_case.second),
            (&test_case.second, &test_case.first),
        ] {
            let intersection = first.intersect(second);
            assert_eq!(intersection, test_case.result);
            assert_eq!(first.intersects(second), test_case.result.is_some());
        }
    }

    #[test]
    fn test_is_non_empty() {
        struct TestCase(Bound<i32>, Bound<i32>, bool);
        let cases = vec![
            TestCase(Bound::Included(1), Bound::Included(1), true),
            TestCase(Bound::Included(1), Bound::Excluded(1), false),
            TestCase(Bound::Excluded(1), Bound::Included(1), false),
            TestCase(Bound::Excluded(1), Bound::Excluded(1), false),
            // No integer lies between 1 and 2.
            TestCase(Bound::Excluded(1), Bound::Excluded(2), false),
            TestCase(Bound::Excluded(1), Bound::Excluded(3), true),
            TestCase(Bound::Excluded(2), Bound::Excluded(1), false),
            TestCase(Bound::Unbounded, Bound::Included(1), true),
            TestCase(Bound::Unbounded, Bound::Excluded(1), true),
            TestCase(Bound::Included(1), Bound::Unbounded, true),
            TestCase(Bound::Excluded(1), Bound::Unbounded, true),
            TestCase(Bound::Unbounded, Bound::Unbounded, true),
        ];
        for case in cases {
            assert_eq!(ComparableRange::new(case.0, case.1).non_empty(), case.2);
        }
    }

    #[test]
    fn test_is_non_empty_for_byte_keys() {
        let b = || Bytes::from_static(b"b");
        let next = || Bytes::from_static(b"b\0");
        let cases = vec![
            // No key lies between "b" and "b\0".
            (Bound::Excluded(b()), Bound::Excluded(next()), false),
            (Bound::Excluded(b()), Bound::Included(next()), true),
            (Bound::Included(b()), Bound::Excluded(next()), true),
            (
                Bound::Excluded(b()),
                Bound::Excluded(Bytes::from_static(b"b\0\0")),
                true,
            ),
            (
                Bound::Excluded(b()),
                Bound::Excluded(Bytes::from_static(b"c")),
                true,
            ),
        ];
        for (start, end, expected) in cases {
            assert_eq!(ComparableRange::new(start, end).non_empty(), expected);
        }

        // The overlap is ("b", "b\0"), so the intersection is empty.
        let after_b = ComparableRange::new(Bound::Excluded(b()), Bound::Unbounded);
        let before_next = ComparableRange::new(Bound::Unbounded, Bound::Excluded(next()));
        assert_eq!(after_b.intersect(&before_next), None);
    }

    #[test]
    fn test_is_ordered() {
        let k = || Bytes::from_static(b"k");
        let next = || Bytes::from_static(b"k\0");
        // Each case is (start, end, is_ordered, non_empty).
        let cases = vec![
            // Only these bounds are in order and hold no key.
            (Bound::Excluded(k()), Bound::Excluded(next()), true, false),
            (Bound::Included(k()), Bound::Included(k()), true, true),
            (Bound::Included(k()), Bound::Excluded(k()), false, false),
            (Bound::Excluded(k()), Bound::Included(k()), false, false),
            (Bound::Excluded(k()), Bound::Excluded(k()), false, false),
            (Bound::Included(next()), Bound::Included(k()), false, false),
        ];
        for (start, end, is_ordered, non_empty) in cases {
            let range = ComparableRange::new(start, end);
            assert_eq!(range.is_ordered(), is_ordered, "{range:?}");
            assert_eq!(range.non_empty(), non_empty, "{range:?}");
        }
    }
}

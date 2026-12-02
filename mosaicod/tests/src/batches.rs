//! Compares the rows of two lists of record batches, wherever the batches are cut.

use arrow::array::{Array, ArrayRef, RecordBatch};
use arrow::datatypes::SchemaRef;

/// The first difference between the expected and the actual record batches: the schemas are
/// compared first, then the numbers of rows, then the values, row by row. Rows are counted
/// over all the batches of a side, which together can have more rows than a `usize` can hold.
#[derive(Debug, Clone, PartialEq)]
pub enum Mismatch {
    /// One side has no batch, so it has no schema to compare with the other side's one.
    NoBatches {
        /// How many batches were expected.
        expected: usize,
        /// How many batches there are.
        actual: usize,
    },
    /// A batch, on either side, has a schema other than the one of the first expected batch.
    Schema {
        /// The schema of the first expected batch.
        expected: SchemaRef,
        /// The schema that differs from it.
        actual: SchemaRef,
    },
    /// The two sides have different numbers of rows.
    RowCount {
        /// How many rows were expected.
        expected: u128,
        /// How many rows there are.
        actual: u128,
    },
    /// A value differs.
    Value {
        /// The name of the column of the value.
        column: String,
        /// The position of the row of the value, counted from zero over all the batches.
        row: u128,
        /// The expected value, as an array of one element.
        expected: ArrayRef,
        /// The value found, as an array of one element.
        actual: ArrayRef,
    },
}

/// Checks that `actual` holds the rows of `expected`: the same schema, including its metadata,
/// and the same values in the same order. How the rows are split into batches doesn't matter,
/// because a server is free to cut the batches it returns where it likes.
///
/// Two empty lists are equal. An empty list is never equal to a list with batches, even if
/// those have no rows, because an empty list has no schema.
///
/// # Errors
///
/// Returns the first [`Mismatch`] found. The rows are compared in order and, in a row, the
/// columns in the order of the schema: a [`Mismatch::Value`] is the first differing column
/// of the first differing row.
///
/// # Examples
///
/// ```
/// use mosaicod_ext::arrow::testing::dummy_batch;
/// use tests::batches;
///
/// let expected = [dummy_batch(4, 0, 10, 0, 1)];
/// let actual = [dummy_batch(3, 0, 10, 0, 1), dummy_batch(1, 30, 10, 3, 1)];
///
/// assert_eq!(batches::compare(&expected, &actual), Ok(()));
/// ```
pub fn compare(expected: &[RecordBatch], actual: &[RecordBatch]) -> Result<(), Mismatch> {
    let first = match (expected.first(), actual.is_empty()) {
        (None, true) => return Ok(()),
        (Some(first), false) => first,
        _ => {
            return Err(Mismatch::NoBatches {
                expected: expected.len(),
                actual: actual.len(),
            });
        }
    };
    let schema = first.schema();
    if let Some(other) = expected
        .iter()
        .chain(actual)
        .find(|batch| batch.schema() != schema)
    {
        return Err(Mismatch::Schema {
            expected: schema,
            actual: other.schema(),
        });
    }

    let count_rows = |batches: &[RecordBatch]| {
        batches
            .iter()
            .map(|batch| batch.num_rows() as u128)
            .sum::<u128>()
    };
    let (expected_rows, actual_rows) = (count_rows(expected), count_rows(actual));
    if expected_rows != actual_rows {
        return Err(Mismatch::RowCount {
            expected: expected_rows,
            actual: actual_rows,
        });
    }

    // The batches are never joined, which would copy them and fail for batches that don't fit
    // in one, like two batches whose dictionaries have too many values for one dictionary.
    // The rows are compared in pieces instead: each piece ends where a batch ends, on either
    // side. Slicing a batch doesn't copy its values.
    let mut expected = expected.iter().filter(|batch| batch.num_rows() > 0);
    let mut actual = actual.iter().filter(|batch| batch.num_rows() > 0);
    let mut left = (expected.next().cloned(), actual.next().cloned());
    let mut first_row = 0_u128;
    while let (Some(expected_left), Some(actual_left)) = left {
        let rows = expected_left.num_rows().min(actual_left.num_rows());
        let expected_piece = expected_left.slice(0, rows);
        let actual_piece = actual_left.slice(0, rows);
        if let Some(mismatch) = first_value_mismatch(&expected_piece, &actual_piece, first_row) {
            return Err(mismatch);
        }

        first_row += rows as u128;
        let rest = |batch: RecordBatch| {
            (rows < batch.num_rows()).then(|| batch.slice(rows, batch.num_rows() - rows))
        };
        left = (
            rest(expected_left).or_else(|| expected.next().cloned()),
            rest(actual_left).or_else(|| actual.next().cloned()),
        );
    }

    Ok(())
}

/// Returns the first value of `actual` that differs from the one of `expected`, if any. The
/// two batches have the same schema and the same number of rows, and their first row is the
/// row `first_row` of the whole data.
fn first_value_mismatch(
    expected: &RecordBatch,
    actual: &RecordBatch,
    first_row: u128,
) -> Option<Mismatch> {
    // Whole columns are compared first, so that rows are looked at one by one only when
    // something differs.
    if expected.columns() == actual.columns() {
        return None;
    }

    let schema = expected.schema();
    (0..expected.num_rows()).find_map(|row| {
        schema
            .fields()
            .iter()
            .zip(expected.columns().iter().zip(actual.columns()))
            .map(|(field, (expected, actual))| {
                (field, expected.slice(row, 1), actual.slice(row, 1))
            })
            .find(|(_, expected, actual)| expected != actual)
            .map(|(field, expected, actual)| Mismatch::Value {
                column: field.name().clone(),
                row: first_row + row as u128,
                expected,
                actual,
            })
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::{DictionaryArray, Int64Array, RecordBatchOptions};
    use arrow::datatypes::{Int8Type, Schema};
    use mosaicod_ext::arrow::testing::{dummy_batch, dummy_binary_batch, dummy_empty_batch};

    use super::*;

    /// `rows` rows that start at the row `first` of one series, so that consecutive calls give
    /// consecutive pieces of the same data.
    fn piece(first: usize, rows: usize) -> RecordBatch {
        let first = i64::try_from(first).unwrap();
        dummy_batch(rows, 1000 + first * 10, 10, first, 1)
    }

    /// An array with the single value `value`.
    fn one(value: i64) -> ArrayRef {
        Arc::new(Int64Array::from(vec![value]))
    }

    /// `batch` with a schema that differs only by one entry of its metadata.
    fn with_metadata(batch: &RecordBatch) -> RecordBatch {
        let metadata = HashMap::from([("origin".to_owned(), "test".to_owned())]);
        let schema = batch.schema().as_ref().clone().with_metadata(metadata);
        batch.clone().with_schema(Arc::new(schema)).unwrap()
    }

    #[test]
    fn compare_accepts_the_same_rows_however_they_are_cut() {
        let cases: [(&str, Vec<RecordBatch>, Vec<RecordBatch>); 5] = [
            ("no batches at all", vec![], vec![]),
            ("the same batch", vec![piece(0, 7)], vec![piece(0, 7)]),
            (
                "one batch read back as three",
                vec![piece(0, 7)],
                vec![piece(0, 1), piece(1, 4), piece(5, 2)],
            ),
            (
                "three batches read back as two, cut elsewhere",
                vec![piece(0, 1), piece(1, 4), piece(5, 2)],
                vec![piece(0, 3), piece(3, 4)],
            ),
            (
                "batches without rows on both sides",
                vec![dummy_empty_batch(), piece(0, 2)],
                vec![piece(0, 2), dummy_empty_batch(), dummy_empty_batch()],
            ),
        ];

        for (case, expected, actual) in cases {
            assert_eq!(compare(&expected, &actual), Ok(()), "{case}");
        }
    }

    /// Each batch has 100 distinct labels in a dictionary with 8-bit keys, which can't hold
    /// the 200 labels of two batches: the batches can't be joined in one.
    #[test]
    fn compare_accepts_batches_that_do_not_fit_in_one() {
        let labels = |first: usize| {
            let labels: Vec<String> = (first..first + 100).map(|n| n.to_string()).collect();
            let column: DictionaryArray<Int8Type> = labels.iter().map(String::as_str).collect();
            RecordBatch::try_from_iter([("label", Arc::new(column) as ArrayRef)]).unwrap()
        };
        let expected = [labels(0), labels(100)];
        let actual = [labels(0).slice(0, 60), labels(0).slice(60, 40), labels(100)];

        assert_eq!(compare(&expected, &actual), Ok(()));
    }

    #[test]
    fn compare_refuses_a_side_without_batches() {
        let cases = [
            (vec![], vec![piece(0, 2)], (0, 1)),
            (vec![piece(0, 1), piece(1, 1)], vec![], (2, 0)),
            // No rows on either side, but only one side has a schema.
            (vec![], vec![dummy_empty_batch()], (0, 1)),
            (vec![dummy_empty_batch()], vec![], (1, 0)),
        ];

        for (expected, actual, counts) in cases {
            assert_eq!(
                compare(&expected, &actual),
                Err(Mismatch::NoBatches {
                    expected: counts.0,
                    actual: counts.1,
                }),
                "for {counts:?} batches"
            );
        }
    }

    #[test]
    fn compare_refuses_a_batch_with_another_schema() {
        let plain = piece(0, 2);
        let binary = dummy_binary_batch(2, 1000, 10, 1, 4);
        let tagged = with_metadata(&plain);
        let cases = [
            (
                "other columns",
                vec![plain.clone()],
                vec![binary.clone()],
                &binary,
            ),
            (
                "other metadata only",
                vec![plain.clone()],
                vec![tagged.clone()],
                &tagged,
            ),
            (
                "a later actual batch",
                vec![piece(0, 4)],
                vec![plain.clone(), with_metadata(&piece(2, 2))],
                &tagged,
            ),
            (
                "a later expected batch",
                vec![plain.clone(), binary.clone()],
                vec![plain.clone()],
                &binary,
            ),
        ];

        for (case, expected, actual, other) in cases {
            assert_eq!(
                compare(&expected, &actual),
                Err(Mismatch::Schema {
                    expected: plain.schema(),
                    actual: other.schema(),
                }),
                "{case}"
            );
        }
    }

    #[test]
    fn compare_refuses_missing_and_extra_rows() {
        let cases = [
            ("a missing last row", vec![piece(0, 5)], vec![piece(0, 4)]),
            (
                "a missing last batch",
                vec![piece(0, 3), piece(3, 2)],
                vec![piece(0, 3)],
            ),
            (
                "an extra row",
                vec![piece(0, 5)],
                vec![piece(0, 5), piece(5, 1)],
            ),
            ("no rows", vec![piece(0, 5)], vec![dummy_empty_batch()]),
        ];

        for (case, expected, actual) in cases {
            let rows = |batches: &[RecordBatch]| {
                batches.iter().map(|batch| batch.num_rows() as u128).sum()
            };

            assert_eq!(
                compare(&expected, &actual),
                Err(Mismatch::RowCount {
                    expected: rows(&expected),
                    actual: rows(&actual),
                }),
                "{case}"
            );
        }
    }

    /// A batch without columns has a number of rows and no values, so two of them can have
    /// more rows than a `usize` can hold.
    #[test]
    fn compare_counts_more_rows_than_a_usize_can_hold() {
        let rows = |rows: usize| {
            let options = RecordBatchOptions::new().with_row_count(Some(rows));
            RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap()
        };
        let expected = [rows(usize::MAX), rows(1)];

        assert_eq!(compare(&expected, &[rows(1), rows(usize::MAX)]), Ok(()));
        assert_eq!(
            compare(&expected, &[rows(0)]),
            Err(Mismatch::RowCount {
                expected: usize::MAX as u128 + 1,
                actual: 0,
            })
        );
    }

    #[test]
    fn compare_reports_the_first_value_that_differs() {
        let expected = [piece(0, 3), piece(3, 3)];
        // The fifth row, in the second batch, has another value and the right timestamp.
        let changed = [
            piece(0, 4),
            dummy_batch(1, 1040, 10, 99, 1),
            dummy_batch(1, 1050, 10, 77, 1),
        ];
        // The same rows in another order: the first column of the first row differs.
        let swapped = [piece(3, 3), piece(0, 3)];
        // In one batch, the first row has another value and the second row another timestamp:
        // the row comes before the column.
        let both = [RecordBatch::try_new(
            expected[0].schema(),
            vec![
                Arc::new(Int64Array::from(vec![1000, 2000, 1020, 1030, 1040, 1050])),
                Arc::new(Int64Array::from(vec![50, 1, 2, 3, 4, 5])),
            ],
        )
        .unwrap()];

        assert_eq!(
            compare(&expected, &changed),
            Err(Mismatch::Value {
                column: "value".to_owned(),
                row: 4,
                expected: one(4),
                actual: one(99),
            })
        );
        assert_eq!(
            compare(&expected, &swapped),
            Err(Mismatch::Value {
                column: expected[0].schema().field(0).name().clone(),
                row: 0,
                expected: one(1000),
                actual: one(1030),
            })
        );
        assert_eq!(
            compare(&expected, &both),
            Err(Mismatch::Value {
                column: "value".to_owned(),
                row: 0,
                expected: one(0),
                actual: one(50),
            })
        );
    }
}

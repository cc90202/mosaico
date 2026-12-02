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

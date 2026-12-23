
from metadata_validation import validate_metadata

def test_metadata_validation(source_metadata_df, target_metadata_df):

    errors = validate_metadata(
        source_metadata_df,
        target_metadata_df
    )

    errors.show(truncate=False)

    assert errors.count() == 0, "Metadata validation failed"

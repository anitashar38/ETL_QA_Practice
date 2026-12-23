from pyspark.sql.functions import col, to_date, lit

from pyspark.sql.functions import col, to_date, lit

def test_record_count(table_data):

    errors = []

    for table, data in table_data.items():

        source_df = data["source"]
        target_df = data["target"]

        load_column = data["load_date_column"]
        load_date = data["load_date"]

        # Filter source by LoadDate
        source_df = source_df.filter(
            to_date(col(load_column), "dd-MM-yyyy") ==
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        # Filter target by LoadDate
        target_df = target_df.filter(
            to_date(col(load_column), "yyyy-MM-dd") ==
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        source_count = source_df.count()
        target_count = target_df.count()

        print("\nTable:", table)
        print("Source Count:", source_count)
        print("Target Count:", target_count)

        if source_count != target_count:
            errors.append(table)

    assert not errors, f"Count mismatch in tables: {errors}"


def test_reconciliation(table_data):

    errors = []

    for table, data in table_data.items():

        source_df = data["source"]
        target_df = data["target"]

        keys = data["keys"]
        load_column = data["load_date_column"]
        load_date = data["load_date"]

        # Filter source LoadDate (dd-MM-yyyy)
        source_df = source_df.filter(
            to_date(col(load_column), "dd-MM-yyyy") ==
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        # Filter target LoadDate (yyyy-MM-dd)
        target_df = target_df.filter(
            to_date(col(load_column), "yyyy-MM-dd") ==
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        # Missing in target
        missing_in_target = source_df.join(
            target_df, keys, "left_anti"
        )

        # Missing in source
        missing_in_source = target_df.join(
            source_df, keys, "left_anti"
        )

        print("\nTable:", table)

        print("Missing in Target:")
        missing_in_target.show(truncate=False)

        print("Missing in Source:")
        missing_in_source.show(truncate=False)

        if missing_in_target.count() > 0:
            errors.append(table + " - Missing in Target")

        if missing_in_source.count() > 0:
            errors.append(table + " - Missing in Source")

    assert not errors, f"Reconciliation failed: {errors}"
def test_null_validation(table_data):

    errors = []

    for table, data in table_data.items():

        source_df = data["source"]
        target_df = data["target"]

        load_column = data["load_date_column"]
        load_date = data["load_date"]

        # Filter source by LoadDate
        source_df = source_df.filter(
            to_date(col(load_column), "dd-MM-yyyy") ==
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        # Filter target by LoadDate
        target_df = target_df.filter(
            to_date(col(load_column), "yyyy-MM-dd") ==
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        # Get mandatory columns from config
        mandatory_columns = data["mandatory_columns"]

        for column in mandatory_columns:

            source_nulls = source_df.filter(
                col(column).isNull()
            ).count()

            target_nulls = target_df.filter(
                col(column).isNull()
            ).count()

            print("\nTable:", table, "Column:", column)
            print("Source Null Count:", source_nulls)
            print("Target Null Count:", target_nulls)

            if source_nulls > 0:
                errors.append(table + " - Source - " + column)

            if target_nulls > 0:
                errors.append(table + " - Target - " + column)

    assert not errors, f"Null validation failed: {errors}"
def test_duplicate_validation(table_data):

    errors = []

    for table, data in table_data.items():

        source_df = data["source"]
        target_df = data["target"]

        keys = data["keys"]
        load_column = data["load_date_column"]
        load_date = data["load_date"]

        # Filter source by LoadDate
        source_df = source_df.filter(
            to_date(col(load_column), "dd-MM-yyyy") ==
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        # Filter target by LoadDate
        target_df = target_df.filter(
            to_date(col(load_column), "yyyy-MM-dd") ==
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        # Check duplicates in source
        source_duplicates = source_df.groupBy(keys).count().filter(
            col("count") > 1
        )

        # Check duplicates in target
        target_duplicates = target_df.groupBy(keys).count().filter(
            col("count") > 1
        )

        print("\nTable:", table)
        print("Source Duplicates:")
        source_duplicates.show(truncate=False)

        print("Target Duplicates:")
        target_duplicates.show(truncate=False)

        if source_duplicates.count() > 0:
            errors.append(table + " - Source Duplicates")

        if target_duplicates.count() > 0:
            errors.append(table + " - Target Duplicates")

    assert not errors, f"Duplicate validation failed: {errors}"

def test_column_level_validation(table_data):

        errors = []

        for table, data in table_data.items():

            source_df = data["source"]
            target_df = data["target"]

            keys = data["keys"]
            load_column = data["load_date_column"]
            load_date = data["load_date"]

            # Filter source by LoadDate
            source_df = source_df.filter(
                to_date(col(load_column), "dd-MM-yyyy") ==
                to_date(lit(load_date), "yyyy-MM-dd")
            )

            # Filter target by LoadDate
            target_df = target_df.filter(
                to_date(col(load_column), "yyyy-MM-dd") ==
                to_date(lit(load_date), "yyyy-MM-dd")
            )

            # Columns handled separately by transformation validation
            transformation_columns = ["City", "State", load_column]

            # Compare remaining common non-key columns
            columns = [
                column for column in source_df.columns
                if column in target_df.columns
                   and column not in keys
                   and column not in transformation_columns
            ]

            # Join source and target using keys
            joined_df = source_df.alias("src").join(
                target_df.alias("tgt"),
                keys,
                "inner"
            )

            for column in columns:

                mismatch = joined_df.filter(
                    ~col("src." + column).eqNullSafe(col("tgt." + column))
                )

                print("\nTable:", table, "Column:", column)
                print("Mismatch Count:", mismatch.count())
                mismatch.select(
                    col("src." + keys[0]).alias("Key"),
                    col("src." + column).alias("Source_Value"),
                    col("tgt." + column).alias("Target_Value")
                ).show(truncate=False)

                if mismatch.count() > 0:
                    errors.append(table + " - " + column)

            print("\n")

        assert not errors, f"Column-level validation failed: {errors}"
def test_load_date_audit_validation(table_data):

    errors = []

    for table, data in table_data.items():

        source_df = data["source"]
        target_df = data["target"]

        keys = data["keys"]
        load_column = data["load_date_column"]
        load_date = data["load_date"]

        # Check source LoadDate
        source_invalid = source_df.filter(
            to_date(col(load_column), "dd-MM-yyyy") !=
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        # Check target LoadDate
        target_invalid = target_df.filter(
            to_date(col(load_column), "yyyy-MM-dd") !=
            to_date(lit(load_date), "yyyy-MM-dd")
        )

        print("\nTable:", table)

        # Display source invalid records
        print("Source Invalid Records:")

        for row in source_invalid.select(
            *keys, load_column
        ).collect():
            print(row)

        # Display target invalid records
        print("Target Invalid Records:")

        for row in target_invalid.select(
            *keys, load_column
        ).collect():
            print(row)

        source_count = source_invalid.count()
        target_count = target_invalid.count()

        print("Source Invalid Count:", source_count)
        print("Target Invalid Count:", target_count)

        if source_count > 0:
            errors.append(table + " - Source LoadDate")

        if target_count > 0:
            errors.append(table + " - Target LoadDate")

    assert not errors, f"LoadDate audit validation failed: {errors}"


def test_scd2_validation(table_data):

    errors = []

    # Get CLAIMS table
    data = table_data["CLAIMS"]

    source_df = data["source"]
    target_df = data["target"]

    load_column = data["load_date_column"]
    load_date = data["load_date"]

    # SCD2 composite keys
    keys = ["ClaimID", "RecVersion"]

    # Filter source using configured LoadDate
    source_df = source_df.filter(
        to_date(col(load_column), "dd-MM-yyyy") ==
        to_date(lit(load_date), "yyyy-MM-dd")
    )

    # Filter target using configured LoadDate
    target_df = target_df.filter(
        to_date(col(load_column), "yyyy-MM-dd") ==
        to_date(lit(load_date), "yyyy-MM-dd")
    )

    # Check duplicate versions in source
    source_duplicates = source_df.groupBy(keys).count().filter(
        col("count") > 1
    )

    # Check duplicate versions in target
    target_duplicates = target_df.groupBy(keys).count().filter(
        col("count") > 1
    )

    # Display results
    print("\n========== SCD2 VALIDATION ==========")

    print("\nSource Duplicate ClaimID + RecVersion:")
    source_duplicates.show(truncate=False)

    print("\nTarget Duplicate ClaimID + RecVersion:")
    target_duplicates.show(truncate=False)

    # Validate source
    if source_duplicates.count() > 0:
        errors.append("Source duplicate ClaimID + RecVersion")

    # Validate target
    if target_duplicates.count() > 0:
        errors.append("Target duplicate ClaimID + RecVersion")

    # Final result
    assert not errors, f"SCD2 validation failed: {errors}"

    print("\nSCD2 Validation Passed")

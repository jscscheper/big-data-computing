#!/usr/bin/env python3

"""
Big Data Computing (BDC) assignment 5.

By Jamie Scheper (373689)

Usage:
    python3 assignment5.py [GBFF_FILES...] [-o output.csv]
"""

import argparse
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, min, max, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from Bio import SeqIO

# Constants
DEFAULT_GBFF_PATH = "/data/datasets/NCBI/refseq/ftp.ncbi.nlm.nih.gov/refseq/release/archaea/archaea.2.genomic.gbff"
CODING_FEATURES = ["CDS", "propeptide", "mat_peptide"]

# Schema for Spark DataFrame
SCHEMA = StructType([
    StructField("organism", StringType(), True),
    StructField("type", StringType(), True),
    StructField("length", IntegerType(), True)
])


def parse_arguments():
    """Parses all the command-line arguments."""
    parser = argparse.ArgumentParser(description="Big Data Computing Assignment 5 by Jamie Scheper")
    parser.add_argument(
        "gbff_files", 
        nargs='*', 
        help="One or more GenBank Format Files (GBFF) to process."
    )
    parser.add_argument(
        "-o", 
        dest="csvfile", 
        nargs='?', 
        const="output.csv", 
        default=None, 
        help="Optional CSV output file name. Defaults to 'output.csv' if flag is present without value."
    )
    return parser.parse_args()


def create_session():
    """Creates a Spark session."""
    return SparkSession.builder \
        .appName("Assignment5") \
        .master("local[*]") \
        .getOrCreate()


def extract_features(gbff_file):
    """
    Extracts features from a GenBank Format File (GBFF).
    Yields a dictionary for each feature containing organism, type, and length.
    """
    try:
        with open(gbff_file, 'r') as inputfile:
            for record in SeqIO.parse(inputfile, 'genbank'):
                organism = None
                for feature in record.features:
                    if 'organism' in feature.qualifiers:
                        organism = feature.qualifiers['organism'][0]

                    if feature.type in ['CDS', 'gene', 'ncRNA', 'propeptide', 'rRNA', 'mat_peptide']:
                        # Skip if location is ambiguous (fuzzy)
                        loc_str = str(feature.location)
                        if "<" in loc_str or ">" in loc_str:
                            continue

                        start = feature.location.start
                        end = feature.location.end

                        yield {
                            'organism': organism,
                            'type': str(feature.type),
                            'length': int(end - start)
                        }
    except FileNotFoundError:
        print(f"Error: File not found: {gbff_file}")
    except Exception as e:
        print(f"Error processing file {gbff_file}: {e}")


def process_all_files(files):
    """Generator to process multiple files sequentially."""
    for file_path in files:
        yield from extract_features(file_path)


def main():
    """Main function."""
    args = parse_arguments()
    spark = create_session()

    # Determine files to process
    files_to_process = args.gbff_files if args.gbff_files else [DEFAULT_GBFF_PATH]
    print(f"Processing files: {files_to_process}")

    features_generator = process_all_files(files_to_process)
    
    # Create and cache DataFrame
    df = spark.createDataFrame(features_generator, schema=SCHEMA)
    df.cache()

    # Question 1
    question_1 = df.groupBy('organism').count().agg(avg("count"))

    # Prepare filtered DataFrame for subsequent questions
    df_coding = df.filter(col('type').isin(CODING_FEATURES))
    df_coding.cache()

    # Question 2
    total_count = df.count()
    coding_count = df_coding.count()
    non_coding_count = total_count - coding_count
    question_2 = coding_count / non_coding_count if non_coding_count > 0 else 0

    # Question 3
    proteins = df_coding.groupBy('organism').count()
    min_prot = proteins.agg(min('count'))
    max_prot = proteins.agg(max('count'))

    # Question 4
    # Save to directory (Spark format)
    df_coding.write.mode('overwrite').save("coding_df")

    # Question 5
    question_5 = df.agg(avg('length'))

    # Output results
    try:
        q1_res = question_1.first()[0]
        q3_min = min_prot.first()[0]
        q3_max = max_prot.first()[0]
        q5_res = question_5.first()[0]

        print(f'question 1: {q1_res}')
        print(f'question 2: {question_2}')
        print(f'question 3: min: {q3_min}; max: {q3_max}')
        print(f'question 5: {q5_res}')

        # CSV Output if requested
        if args.csvfile:
            answers = {
                'question1': q1_res,
                'question2': question_2,
                'question3a': q3_min,
                'question3b': q3_max,
                'question5': q5_res
            }
            output_file = args.csvfile if args.csvfile is not None else 'output.csv'
            pd.DataFrame([answers]).to_csv(output_file, index=False)
            print(f"Results written to {output_file}")

    except Exception as e:
        print(f"Error calculating or displaying results: {e}")
        # Potentially empty DataFrame if no records found


if __name__ == "__main__":
    main()



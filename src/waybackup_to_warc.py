import glob
import os
import sys
import pandas as pd
from warcio.warcwriter import WARCWriter
from warcio.statusandheaders import StatusAndHeaders
import csv
from datetime import datetime
from logging_config import get_logger


COMBINED_CSV_PATH = "combined_output.csv"
logger = get_logger(__name__)

def remove_port_80(url):
    if ":80" in url:
        return url.replace(":80", "")
    return url

def process_csv(file_path):
    data = pd.read_csv(file_path)
    data['url_archive'] = data['url_archive'].apply(remove_port_80)
    data['url_origin'] = data['url_origin'].apply(remove_port_80)
    return data

def write_404_warc_entry(writer, url, warc_date):
    http_headers = StatusAndHeaders('404 Not Found', [('Content-Type', 'text/html')], protocol='HTTP/1.0')
    warc_type = 'response'
    record = writer.create_warc_record(
        url,
        warc_type,
        payload = None,
        http_headers = http_headers,
        warc_headers_dict={'WARC-Date': warc_date} if warc_date else None
    )
    logger.debug(f"Writing 404 record for URL: {url}")
    writer.write_record(record)

def write_500_warc_entry(writer, url, warc_date):
    http_headers = StatusAndHeaders('500 Internal Server Error', [('Content-Type', 'text/html')], protocol='HTTP/1.0')
    warc_type = 'response'
    record = writer.create_warc_record(
        url,
        warc_type,
        payload = None,
        http_headers = http_headers,
        warc_headers_dict={'WARC-Date': warc_date} if warc_date else None
    )
    logger.debug(f"Writing 500 record for URL: {url}")
    writer.write_record(record)

def create_warc_gz(data, output_dir, output_filename, max_size_bytes=1073741824):
    """
    Creates compressed WARC (Web ARChive) files (.warc.gz) from a list of data entries.
    Automatically splits into multiple files when reaching the size threshold.
    
    Each entry in `data` should be a dictionary containing at least the following keys:
        - 'url_origin': The original URL of the resource.
        - 'file': The local file path to the resource content.
        - 'timestamp': The timestamp of the capture in 'YYYYMMDDHHMMSS' format.
        - 'response': The HTTP response code as a string or integer (e.g., '200', '404', '500').
    
    The function processes each entry and writes a corresponding WARC record:
        - For HTTP 404 and 500 responses, special WARC records are created using helper functions.
        - For successful responses (HTTP 200), the content is read from the specified file and written as a WARC response record.
        - The content type is inferred from the file extension.
        - If the file does not exist, the entry is skipped and a warning is logged.
    
    Parameters:
        data (list of dict): List of dictionaries containing resource metadata and file paths.
        output_dir (str): Directory where the output WARC file will be saved.
        output_filename (str): Base name for the output WARC files (without extension).
        max_size_bytes (int): Maximum size in bytes for each WARC file (default: 1GB = 1.073.741.824 bytes).
    
    Side Effects:
        - Creates the output directory if it does not exist.
        - Writes one or more compressed WARC files to disk.
        - Logs progress and summary information.
    
    Returns:
        None
    """

    if not data:
        logger.warning(f"No data to write for '{output_filename}'. Skipping WARC creation.")
        return

    total_counter = 0
    success_counter = 0
    internal_service_error_counter = 0
    not_found_counter = 0
    
    # Multi-WARC support
    warc_file_number = 1
    current_size = 0
    
    os.makedirs(output_dir, exist_ok=True)
    
    # Create the first WARC file
    warc_path = os.path.join(output_dir, f"{output_filename}-{warc_file_number:04d}.warc.gz")
    logger.info(f"Creating WARC file: {warc_path}")
    stream = open(warc_path, 'wb')
    writer = WARCWriter(stream, gzip=True)
    
    for row in data:
        total_counter += 1
        response_code = str(row['response']).strip()
        url = row['url_origin']
        file_path = row['file']

        if total_counter % 5000 == 0:
            logger.debug(f"Processing entry number: {total_counter}:")
        # Convert timestamp to ISO 8601 format for WARC-Date
        try:
            dt = datetime.strptime(row['timestamp'].strip(), "%Y%m%d%H%M%S")
            warc_date = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        except Exception as e:
            logger.error(f"Invalid timestamp {row['timestamp']}: {e}")
            warc_date = None

        # Check if we need to create a new WARC file
        if current_size >= max_size_bytes:
            # Close current WARC file
            stream.close()
            logger.info(f"Completed WARC file: {warc_path} (Size: {current_size / (1024**3):.2f} GB)")
            
            # Create new WARC file
            warc_file_number += 1
            current_size = 0
            warc_path = os.path.join(output_dir, f"{output_filename}-{warc_file_number:04d}.warc.gz")
            logger.info(f"Creating WARC file: {warc_path}")
            stream = open(warc_path, 'wb')
            writer = WARCWriter(stream, gzip=True)

        # As 404 AND 500 

        if response_code == '404':
            write_404_warc_entry(writer, url, warc_date)
            not_found_counter += 1
            # Track approximate size for 404 record (small overhead)
            current_size += 500  # Approximate size of 404 record
            continue
        elif response_code == '500':
            write_500_warc_entry(writer, url, warc_date)
            internal_service_error_counter += 1
            # Track approximate size for 500 record (small overhead)
            current_size += 500  # Approximate size of 500 record
            continue

    
        if not os.path.isfile(file_path):
            logger.debug(f"File not found: {file_path}")
            logger.debug(f"Timestamp for URL is: {row['timestamp']}")
            logger.debug(f"Response code is: {row['response']}")
            # TODO: If response code is 404 a 404 record should be created
            # TODO: If response code is 500 a 500 record should be created etc. 
            continue

        # Set content type based on file extension (simple default)
        content_type = 'text/html'
        ext = os.path.splitext(file_path)[1].lower()
        if ext in ['.jpg', '.jpeg']:
            content_type = 'image/jpeg'
        elif ext == '.png':
            content_type = 'image/png'
        elif ext == '.gif':
            content_type = 'image/gif'
        elif ext == '.css':
            content_type = 'text/css'
        elif ext == '.js':
            content_type = 'application/javascript'
        elif ext == '.pdf':
            content_type = 'application/pdf'
        elif ext == '.txt':
            content_type = 'text/plain'

    
        http_headers = StatusAndHeaders('200 OK', [('Content-Type', content_type)], protocol='HTTP/1.0')
        warc_type = 'response'

        with open(file_path, 'rb') as payload:
            record = writer.create_warc_record(
                url,
                warc_type,
                payload=payload,
                http_headers=http_headers,
                warc_headers_dict={'WARC-Date': warc_date} if warc_date else None
            )
            writer.write_record(record)
        success_counter += 1
        
        # Track the size of the file that was just written
        current_size += os.path.getsize(file_path)

    # Close the last WARC file
    stream.close()
    logger.debug(f"Completed WARC file: {warc_path})")
    
    logger.info(
        f"\nWARC creation summary:\n"
        f"  Successful records:     {success_counter}\n"
        f"  Not found (404):        {not_found_counter}\n"
        f"  Internal errors (500):  {internal_service_error_counter}\n"
        f"  Total processed:        {len(data)}\n"
        f"  Total WARC files:       {warc_file_number}"
    )

def read_csv(input_csv):
    with open(input_csv, newline='', encoding='utf-8') as csvfile:
        reader = csv.DictReader(csvfile)
        return list(reader)

def process_csv_file(csv_file_path, output_dir, output_filename):
    if not os.path.isfile(csv_file_path):
        logger.warning(f"CSV file not found: {csv_file_path}. Skipping WARC creation.")
        return
    data = read_csv(csv_file_path)
    if not data:
        logger.warning(f"CSV file is empty: {csv_file_path}. Skipping WARC creation.")
        return
    create_warc_gz(data, output_dir, output_filename)

def combine_csv_files(input_directory, output_file):
    """
    Combines all CSV files in the specified directory into a single CSV file.
    This is used to aggregate the multiple CSV files constructed when downloading content from the Internet Archive into one for further processing into WARC files.
    """
    # Find all CSV files in the directory
    csv_files = sorted(glob.glob(os.path.join(input_directory, "*.csv")))
    
    if not csv_files:
        logger.error(f"No CSV files found in directory: {input_directory}")
        logger.error(f"Directory exists: {os.path.exists(input_directory)}")
        logger.error(f"Directory is a directory: {os.path.isdir(input_directory)}")
        if os.path.exists(input_directory):
            logger.error(f"Contents: {os.listdir(input_directory)[:10]}")  # Show first 10 items
        sys.exit(1)
    
    logger.info(f"Found {len(csv_files)} CSV files")
    
    # Read and concatenate all CSV files with error handling
    df_list = []
    for f in csv_files:
        try:
            logger.debug(f"Reading: {f}")
            df = pd.read_csv(f, on_bad_lines='warn')
            df_list.append(df)
        except Exception as e:
            logger.error(f"Reading file {f}: {type(e).__name__}: {e}")
            continue
    
    if not df_list:
        logger.error("No valid CSV files could be read")
        sys.exit(1)
    
    combined_df = pd.concat(df_list, ignore_index=True)
    # Write the combined DataFrame to a new CSV file
    combined_df.to_csv(output_file, index=False)
    logger.debug(f"Combined {len(df_list)} files into {output_file}")
          

def main():
    """
    Main entry point for the script. Expects two command-line arguments: the path to a directory with multiple CSV files and the desired filename for the output warc.gx file.
    - Combines CSV files from the provided path into a single file with the name 'combined_output.csv'.
    - Processes the combined CSV file and generates a warc.gz file using the specified output filename.
    Usage:
        python main.py <csv_file_path> <output_filename>
    """

    if len(sys.argv) < 3:
        logger.error("Usage: python main.py <csv_file_path> <output_filename>")
        sys.exit(1)

    csv_file_path = sys.argv[1]
    output_filename = sys.argv[2]
    
    combine_csv_files(csv_file_path, COMBINED_CSV_PATH)
    process_csv_file(COMBINED_CSV_PATH, 'output', output_filename)



if __name__ == "__main__":
    main()
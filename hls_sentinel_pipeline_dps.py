#!/usr/bin/env python3

"""
DPS-ready Sentinel2 -> HLS processing pipeline

Key DPS features:
- CLI arguments
- Uses /tmp for intermediate work
- Uses OUTPUT_DIR for DPS-collected outputs
- Uploads final outputs to S3
- Safe logging
- Proper failure handling
- Requester-pays compatible
"""

import os
import sys
import glob
import json
import shutil
import logging
import argparse
from pathlib import Path

import subprocess
import rasterio as rio
from osgeo import gdal

import boto3
from botocore.config import Config
import earthaccess
from maap.maap import MAAP
from rasterio.session import AWSSession

import time
import fsspec
import s3fs
import csv
import pandas as pd
import numpy as np
import xml.etree.ElementTree as ET
from datetime import datetime
from urllib.parse import urlparse
from collections import defaultdict

# =============================================================================
# CONFIG
# =============================================================================
LOG_DIR = "/tmp/logs"
os.makedirs(LOG_DIR, exist_ok=True)

TMP_DIR = "/tmp/hls_work"
os.makedirs(TMP_DIR, exist_ok=True)

# DPS harvest directory
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/tmp/dps_output")
os.makedirs(OUTPUT_DIR, exist_ok=True)
TARGET_DIM = 3660  # Fixed HLS S30 image structure (3660 x 3660 pixels)

# Your MAAP S3 bucket
S3_BUCKET = "maap-ops-workspace"
S3_PREFIX = "shared/clearwater/sentinel_v0_sample_granules"

# GDAL tuning
gdal.SetConfigOption("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")
gdal.SetConfigOption("CPL_TMPDIR", "/tmp")
gdal.SetConfigOption("AWS_REQUEST_PAYER", "requester")
gdal.SetConfigOption("CPL_VSIL_CURL_ALLOWED_EXTENSIONS", ".TIF,.tif,.vrt")

# =============================================================================
# LOGGING
# =============================================================================

logger = logging.getLogger("hls_pipeline")

logger.setLevel(logging.INFO)

formatter = logging.Formatter(
    "%(asctime)s %(levelname)s %(message)s"
)

#
# Console handler
#
console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)

# #
# # File handler
# #
# file_handler = logging.FileHandler(LOG_FILE)
# file_handler.setFormatter(formatter)

#
# Attach handlers
#
logger.addHandler(console_handler)
# logger.addHandler(file_handler)

# =============================================================================
# AWS / MAAP SETUP
# =============================================================================

def configure_requester_pays():

    logger.info("Configuring requester-pays credentials")

    maap = MAAP(maap_host="api.maap-project.org")

    os.environ["EARTHDATA_USERNAME"] = maap.secrets.get_secret("EARTHDATA_USERNAME")
    os.environ["EARTHDATA_PASSWORD"] = maap.secrets.get_secret("EARTHDATA_PASSWORD")
    
    credentials = maap.aws.requester_pays_credentials()    
    boto3_session = boto3.Session(
        aws_access_key_id=credentials["aws_access_key_id"],
        aws_secret_access_key=credentials["aws_secret_access_key"],
        aws_session_token=credentials["aws_session_token"],
    )

    aws_session = AWSSession(
        boto3_session,
        requester_pays=True
    )

    return maap, aws_session


# =============================================================================
# DOWNLOAD HLS REFERENCE GRANULE
# =============================================================================

def hls_s30_granule(maap, MGRS_TILE, DATE):
    date = DATE
    date_range = f"{date}T00:00:00Z,{date}T23:59:59Z" #'2021-03-28T00:00:00Z,2021-03-28T23:59:59Z'
    mgrs_tile = MGRS_TILE #'19HFT'
    ##### search CMR
    results = maap.searchGranule(
        # concept_id=COLLECTION_ID,
        short_name='HLSS30',
        temporal=date_range,
        readable_granule_name=f"HLS.S30.T{mgrs_tile}.*",
        cmr_host='cmr.earthdata.nasa.gov',
    )
    urls = []
    # Loop through granules
    for granule in results:
        access_urls = granule["Granule"]["OnlineAccessURLs"]["OnlineAccessURL"]       
        for entry in access_urls:
            url = entry["URL"]          
            # Keep only HTTPS (skip S3 for now)
            if not url.startswith("https"):
                continue            
            # Filter bands
            if any(b in url for b in ["B01", "B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B09", "B10", "B11", "B12", "Fmask"]):
                urls.append(url)   
    # Check results and download data
    # This will prompt for your Earthdata credentials or use your .netrc if it exists
    auth = earthaccess.login()
    for u in urls:
        logger.info(u)
        parsed = urlparse(u)
        key = parsed.path.lstrip("/").split("/", 1)[1]
        file_path = os.path.join(OUTPUT_DIR, os.path.basename(key))
        # earthaccess can download directly from links if they are granules
        if os.path.exists(file_path):
            logger.info("The file exists!")
        else:
            response = earthaccess.download(u, local_path=OUTPUT_DIR)
    logger.info(f"Downloaded {len(downloaded_files)} files")

    return downloaded_files
    
def download_s30_granule(MGRS_TILE, DATE):
#need to deal with EarthAccess credentials on DPS
    logger.info(f"Downloading HLS S30 for {MGRS_TILE} {DATE}")


    earthaccess.login(strategy="environment")

    results = earthaccess.search_data(
        short_name="HLSS30",
        temporal=(DATE, DATE),
        granule_name=f"*T{MGRS_TILE}*"
    )

    if len(results) == 0:
        raise RuntimeError(
            f"No HLS granule found for {MGRS_TILE} {DATE}"
        )

    downloaded_files = earthaccess.download(
        results,
        local_path=OUTPUT_DIR
    )

    logger.info(f"Downloaded {len(downloaded_files)} files")

    return downloaded_files

# =============================================================================
# PROCESS Sentinel-2
# =============================================================================
def find_sentinel_scene(base, mgrs, date):
    fs = s3fs.S3FileSystem(anon=False, requester_pays=True)
    utmzone = int(mgrs[:2])
    latband = mgrs[2]
    sgrid = mgrs[-2:]
    year = date[:4]
    month = int(date[4:6])
    day = date[6:]
    prefix = f"{base}/{utmzone}/{latband}/{sgrid}/{year}/{month}/"
    dirs = fs.ls(prefix)
    return [d for d in dirs if date in d and "0_L2A" in d]

def parse_stac_metadata(json_path):
    with open(json_path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    
    meta_map = {}
    assets = data.get("assets", {})
    
    for asset_key, asset_info in assets.items():
        # Map filenames or band patterns back to asset key structures
        # e.g., 'B02' or 'blue' inside the asset key or file href string
        raster_bands = asset_info.get("raster:bands", [])
        if raster_bands and isinstance(raster_bands, list):
            band_info = raster_bands[0]
            meta_map[asset_key] = {
                "nodata": band_info.get("nodata"),
                "scale": band_info.get("scale", 1.0),    # Default to 1 if missing
                "offset": band_info.get("offset", 0.0)   # Default to 0 if missing
            }
    return meta_map
    
def sentinel_sr_granule(MGRS_TILE, DATE):
    mgrs = MGRS_TILE
    date = datetime.strptime(DATE,"%Y-%m-%d").strftime("%Y%m%d")
    julian_date = datetime.strptime(DATE,"%Y-%m-%d").strftime("%Y%j")
    # bands = ["B01", "B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B09", "B11", "B12"]
    base="s3://sentinel-cogs/sentinel-s2-l2a-cogs"
    paths = find_sentinel_scene(base, mgrs, date)
    logger.info(paths[0])
    parts = paths[0].split("/")
    folder = parts[-1]
    # 1. Target directory & S3 structure
    bucket_name = "sentinel-cogs"
    prefix = paths[0].split("/", 1)[1]
    local_download_dir = f"/{TMP_DIR}/{folder}/"
    os.makedirs(local_download_dir, exist_ok=True)
    
    # 2. Configure Client to acknowledge Requester Pays
    s3_client = boto3.client(
        "s3", 
        config=Config(signature_version="s3v4")
    )
    
    # 3. List and download all files inside the granule folder
    response = s3_client.list_objects_v2(
        Bucket=bucket_name, 
        Prefix=prefix, 
        RequestPayer="requester"
    )
    
    if "Contents" in response:
        for obj in response["Contents"]:
            s3_key = obj["Key"]
            filename = os.path.basename(s3_key)
            
            # Skip directories/empty keys
            if not filename:
                continue
                
            local_file_path = os.path.join(local_download_dir, filename)
            logger.info(f"Downloading: {filename}...")
            
            # Execute download with requester pays flag
            s3_client.download_file(
                Bucket=bucket_name,
                Key=s3_key,
                Filename=local_file_path,
                ExtraArgs={"RequestPayer": "requester"}
            )
        logger.info("Download complete!")
    else:
        logger.info("Could not find files or permission denied.")
    
    # --- CONFIGURATION ---
    # Define configurations to skip the band string match loop
    # Map filename abbreviations to STAC asset dictionary names
    BAND_CONFIG = {
        "B01": {"asset": "coastal",  "type": "60m"},
        "B02": {"asset": "blue",     "type": "10m"},
        "B03": {"asset": "green",    "type": "10m"},
        "B04": {"asset": "red",      "type": "10m"},
        "B05": {"asset": "rededge1", "type": "20m"},
        "B06": {"asset": "rededge2", "type": "20m"},
        "B07": {"asset": "rededge3", "type": "20m"},
        "B08": {"asset": "nir",      "type": "10m"},
        "B8A": {"asset": "nir08",    "type": "20m"},
        "B09": {"asset": "nir09",    "type": "60m"},
        # "B10": {"asset": "cirrus",   "type": "60m"},
        "B11": {"asset": "swir16",   "type": "20m"},
        "B12": {"asset": "swir22",   "type": "20m"}
    }
    
    # --- STEP 1: PARSE STAC JSON METADATA ---
    # File auxiliary JSON
    aux_json_path = f"{local_download_dir}/{folder}.json" 
    with open(aux_json_path, 'r', encoding='utf-8') as f:
        stac_data = json.load(f)

    # --- STEP 2: STAC DICTIONARY LOOKUP (NO FILENAME LOOP) ---
    # Create an optimized direct lookup map out of the STAC asset structure
    meta_lookup = {}
    for key, info in stac_data.get("assets", {}).items():
        if "raster:bands" in info:
            band_info = info["raster:bands"][0]
            filename_key = os.path.basename(info.get("href", ""))
            meta_lookup[filename_key] = {
                "nodata": band_info.get("nodata", None),
                "scale": band_info.get("scale", 1.0),
                "offset": band_info.get("offset", 0.0)
            }
    
    tiff_paths = []
    for filepath in glob.glob(os.path.join(local_download_dir, "*.tif")):
        filename = os.path.basename(filepath)
        band_id = next((b for b in BAND_CONFIG if b in filename), None)
        
        if not band_id:
            continue  # File isn't a targeted band
            
        config = BAND_CONFIG[band_id]
        meta = meta_lookup.get(filename, {"nodata": 0, "scale": 1.0, "offset": 0.0})
        
        logger.info(f"HLS Processing {filename} ({config['type']})...")
        
        # Read spatial elements using GDAL
        src_ds = gdal.Open(filepath)
        band = src_ds.GetRasterBand(1)
        img_data = band.ReadAsArray()
        
        # Fetch grid details and substitute dynamically
        input_nrow, input_ncol = img_data.shape
        src_nodata = meta["nodata"] if meta["nodata"] is not None else band.GetNoDataValue()
        if src_nodata is None: src_nodata = 0
        dst_nodata = -9999.0
        
        # Route matrix processing logic based on HLS rulesets
        if config["type"] == "60m":
            resampled_data = hls_resample_60m_to_30m(img_data)
        elif config["type"] == "20m":
            resampled_data = hls_resample_20m_to_30m(img_data, src_nodata)
        elif config["type"] == "10m":
            resampled_data = hls_resample_10m_to_30m(img_data, src_nodata)
            
        # Apply physical calibration from STAC values
        calibrated_data = (resampled_data.astype(np.float32) * meta["scale"]) + meta["offset"]
        # Re-apply background masks post-scaling transformation
        calibrated_data[resampled_data == src_nodata] = dst_nodata
    
        # Write target GeoTIFF array 
        output_filepath = f"{OUTPUT_DIR}/Sentinel2.0.L2A.SR.T{mgrs}.{julian_date}.{filename}"
        driver = gdal.GetDriverByName("GTiff")
        
        # Create target metadata matching HLS grid specifications
        dst_ds = driver.Create(output_filepath, TARGET_DIM, TARGET_DIM, 1, gdal.GDT_Float32)
        
        # Recompute geotransform bounds scale adjustments for a 30m grid footprint
        src_gt = src_ds.GetGeoTransform()
        dst_gt = (src_gt[0], 30.0, src_gt[2], src_gt[3], src_gt[4], -30.0)
        
        dst_ds.SetGeoTransform(dst_gt)
        dst_ds.SetProjection(src_ds.GetProjection())
        
        out_band = dst_ds.GetRasterBand(1)
        out_band.WriteArray(calibrated_data)
        out_band.SetNoDataValue(float(dst_nodata))
        
        # Close pipelines
        dst_ds, src_ds = None, None
        tiff_paths.append(output_filepath)
    logger.info("\nSuccess: Dataset matrices calculated using exact HLS c-code definitions.")
    return tiff_paths


# Python rewrite of HLS S30 resampling algorithm
def hls_resample_60m_to_30m(data):
    """
    Replicates s2at30m 60m upsampling. Maps 1830x1830 to 3660x3660 
    by pixel replication (zoom factor 2) matching HLS grid alignments.
    """
    return np.repeat(np.repeat(data, 2, axis=0), 2, axis=1)

def hls_resample_20m_to_30m(data, nodata_val):
    """
    Replicates s2at30m 20m downsampling. Maps 5490x5490 down to 3660x3660.
    Calculates sub-pixel area-weighted combinations of the 20m array grid blocks.
    """
    # Create target floating placeholder 
    out_grid = np.zeros((TARGET_DIM, TARGET_DIM), dtype=np.float32)
    
    # Pre-mask nodata parameters to ignore bad sensors in averages
    mask = (data != nodata_val)
    valid_data = np.where(mask, data, 0)
    
    # HLS area matrix mapping loop for 20m blocks to 30m grid blocks 
    # Operates blocks natively: 2 target pixels span exactly 3 source pixels (3x20m = 2x30m)
    for i in range(TARGET_DIM):
        src_i = (i * 3) // 2
        # Determine weight offsets based on whether it crosses a grid divide
        w_i0 = 1.0 if (i % 2 == 0) else 0.5
        w_i1 = 0.5 if (i % 2 == 0) else 1.0
        
        for j in range(TARGET_DIM):
            src_j = (j * 3) // 2
            w_j0 = 1.0 if (j % 2 == 0) else 0.5
            w_j1 = 0.5 if (j % 2 == 0) else 1.0
            
            # Extract 2x2 local source quadrant 
            sub_block = valid_data[src_i:src_i+2, src_j:src_j+2]
            sub_mask = mask[src_i:src_i+2, src_j:src_j+2]
            
            # Apply area weights
            weights = np.array([[w_i0*w_j0, w_i0*w_j1], 
                                [w_i1*w_j0, w_i1*w_j1]])
            
            # Slice weights down if near edges
            h, w = sub_block.shape
            weights = weights[:h, :w]
            sub_mask = sub_mask[:h, :w]
            
            # Calculate weighted average for valid pixel spaces
            total_weight = np.sum(weights * sub_mask)
            if total_weight > 0:
                out_grid[i, j] = np.sum(sub_block * weights * sub_mask) / total_weight
            else:
                out_grid[i, j] = nodata_val
                
    return out_grid

def hls_resample_10m_to_30m(data, nodata_val):
    """
    Block averages 10m bands (10980x10980) cleanly to 30m (3660x3660).
    A 3x3 window of 10m pixels maps natively into 1 target 30m block.
    """
    # Reshape into blocks of 3x3 to avoid looping overhead
    view = data.reshape(TARGET_DIM, 3, TARGET_DIM, 3)
    mask = (view != nodata_val)
    
    # Calculate mask weight totals
    valid_counts = mask.sum(axis=(1, 3))
    summed_data = np.where(mask, view, 0).sum(axis=(1, 3))
    
    # Divide safely
    return np.where(valid_counts > 0, summed_data / np.maximum(valid_counts, 1), nodata_val)



def get_nodata(path):
    ds = gdal.Open(path)
    if ds is None:
        raise RuntimeError(f"Could not open input raster: {path}")

    band = ds.GetRasterBand(1)
    nodata = band.GetNoDataValue()
    ds = None
    return nodata


# =============================================================================
# Compare Sentinel-2 and HLS S30
# =============================================================================
def compare_sr(sentinel_sr_paths, hls_paths, mgrs_tile, date):
    logger.info(f"Comparing Sentinel-2 and HLS SR")
    bands = ["B01", "B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B09", "B11", "B12"]
    header = ["BAND","Sentinel_MEAN","HLS_MEAN","Sentinel_STD","HLS_STD",
               "ABS_DIFF_MEAN","ABS_DIFF_STD","ABS_DIFF_MEDIAN","ABS_DIFF_75","ABS_DIFF_95",
               "RATIO_MEAN","RATIO_STD","RATIO_MEDIAN","RATIO_75","RATIO_95",
               "ABS_DIFF_MEAN_95CI","ABS_DIFF_STD_95CI","RATIO_MEAN_95CI","RATIO_STD_95CI"]
    out_stats = f"{OUTPUT_DIR}/SR.T{mgrs_tile}.{date}.csv"
    with open(out_stats, 'w', newline='') as outfile:
        writer = csv.writer(outfile)
        writer.writerow(header)
        for i in range(12):
            sband = next((path for path in sentinel_sr_paths if bands[i] in os.path.basename(path)), None)
            hband = next((path for path in hls_paths if bands[i] in os.path.basename(path)), None)
            with rio.open(sband) as lsrc:
                sentinel = lsrc.read(1, masked=True)
            with rio.open(hband) as src:
                hls = src.read(1, masked=True)*0.0001
            diff = hls - sentinel
            ratio = sentinel/hls
            diff_p50, diff_p75, diff_p95 = np.nanpercentile(np.abs(diff), [50, 75, 95])
            ratio_p50, ratio_p75, ratio_p95 = np.nanpercentile(ratio, [50, 75, 95])
            row_data = [bands[i],sentinel.mean(),hls.mean(),sentinel.std(),hls.std(),
                   np.abs(diff).mean(), np.abs(diff).std(),diff_p50, diff_p75, diff_p95,
                  ratio.mean(), ratio.std(), ratio_p50, ratio_p75, ratio_p95,]            

            diff_mean = diff.mean()
            diff_std = diff.std()
            lower_bound = diff_mean - 2 * diff_std
            upper_bound = diff_mean + 2 * diff_std
            mask = (diff > lower_bound) & (diff < upper_bound)
            row_data.extend([np.mean(np.abs(diff[mask])), np.std(np.abs(diff[mask]))])
            
            ratio_mean = ratio.mean()
            ratio_std = ratio.std()
            lower_bound = ratio_mean - 2 * ratio_std
            upper_bound = ratio_mean + 2 * ratio_std
            mask = (ratio > lower_bound) & (ratio < upper_bound)
            row_data.extend([np.mean(ratio[mask]), np.std(ratio[mask])])
            # Format floats to 5 decimals, keep other data types as they are
            formatted_row = [f"{x:.5f}" if isinstance(x, float) else x for x in row_data]
            writer.writerow(formatted_row)
    return out_stats

def compare_clear_sr(sentinel_sr_paths, hls_paths, mgrs_tile, date):
    logger.info(f"Comparing sentinel and HLS SR of Clear Pixels")
    bands = ["B01", "B02", "B03", "B04", "B05", "B06", "B07", "B08", "B8A", "B09", "B11", "B12"]
    header = ["BAND","Sentinel_MEAN","HLS_MEAN","Sentinel_STD","HLS_STD",
               "ABS_DIFF_MEAN","ABS_DIFF_STD","ABS_DIFF_MEDIAN","ABS_DIFF_75","ABS_DIFF_95",
               "RATIO_MEAN","RATIO_STD","RATIO_MEDIAN","RATIO_75","RATIO_95",
               "ABS_DIFF_MEAN_95CI","ABS_DIFF_STD_95CI","RATIO_MEAN_95CI","RATIO_STD_95CI"]
    out_stats = f"{OUTPUT_DIR}/CLEAR.SR.T{mgrs_tile}.{date}.csv"
    with open(out_stats, 'w', newline='') as outfile:
        writer = csv.writer(outfile)
        writer.writerow(header)
        mband = next((path for path in hls_paths if "Fmask" in os.path.basename(path)), None)
        with rio.open(mband) as msrc:
            logger.info(f"Creating clear mask:{mband}")
            fmask = msrc.read(1, masked=True)
            fmask = fmask.astype(np.uint8)
            # Create individual boolean masks using bitwise AND (&) and left-shift (<<)
            # Bits are 0-indexed, so Bit 1 corresponds to the 2nd position in the byte
            is_cloud = (fmask & (1 << 1)) > 0       # Bit 1: Cloud
            is_shadow = (fmask & (1 << 2)) > 0      # Bit 2: Adjacent to cloud
            is_adjacent = (fmask & (1 << 3)) > 0    # Bit 3: Cloud shadow
            is_snow = (fmask & (1 << 4)) > 0       # Bit 4: Snow/ice
            is_water = (fmask & (1 << 5)) > 0        # Bit 5: Water
            cmask = is_cloud | is_shadow | is_adjacent | is_water | is_snow
            for i in range(12):
                sband = next((path for path in sentinel_sr_paths if bands[i] in os.path.basename(path)), None)
                hband = next((path for path in hls_paths if bands[i] in os.path.basename(path)), None)
                with rio.open(sband) as lsrc:
                    sentinel = lsrc.read(1, masked=True)
                    sentinel.mask = sentinel.mask | cmask
                    with rio.open(hband) as src:
                        hls = src.read(1, masked=True)*0.0001
                        hls.mask = hls.mask | cmask
                        diff = hls - sentinel
                        ratio = sentinel/hls
                        diff_p50, diff_p75, diff_p95 = np.nanpercentile(np.abs(diff), [50, 75, 95])
                        ratio_p50, ratio_p75, ratio_p95 = np.nanpercentile(ratio, [50, 75, 95])
                        row_data = [bands[i],sentinel.mean(),hls.mean(),sentinel.std(),hls.std(),
                               np.abs(diff).mean(), np.abs(diff).std(),diff_p50, diff_p75, diff_p95,
                              ratio.mean(), ratio.std(), ratio_p50, ratio_p75, ratio_p95,]            
            
                        diff_mean = diff.mean()
                        diff_std = diff.std()
                        lower_bound = diff_mean - 2 * diff_std
                        upper_bound = diff_mean + 2 * diff_std
                        mask = (diff > lower_bound) & (diff < upper_bound)
                        row_data.extend([np.mean(np.abs(diff[mask])), np.std(np.abs(diff[mask]))])
                        
                        ratio_mean = ratio.mean()
                        ratio_std = ratio.std()
                        lower_bound = ratio_mean - 2 * ratio_std
                        upper_bound = ratio_mean + 2 * ratio_std
                        mask = (ratio > lower_bound) & (ratio < upper_bound)
                        row_data.extend([np.mean(ratio[mask]), np.std(ratio[mask])])
                        # Format floats to 5 decimals, keep other data types as they are
                        formatted_row = [f"{x:.5f}" if isinstance(x, float) else x for x in row_data]
                        writer.writerow(formatted_row)
    return out_stats
# =============================================================================
# per granule logger
# =============================================================================
def setup_logger(mgrs_tile, date):

    logger = logging.getLogger("hls_pipeline")

    logger.setLevel(logging.INFO)

    #
    # Remove old handlers
    #
    logger.handlers.clear()

    timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%S")

    log_file = os.path.join(
        LOG_DIR,
        f"{mgrs_tile}_{date}_{timestamp}.log"
    )

    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s %(message)s"
    )

    #
    # Console
    #
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)

    #
    # File
    #
    file_handler = logging.FileHandler(log_file)
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger, log_file
    
# =============================================================================
# COPY OUTPUTS TO DPS OUTPUT_DIR
# =============================================================================

def stage_outputs_for_dps(output_files):

    staged = []

    for fp in output_files:

        dst = os.path.join(
            OUTPUT_DIR,
            os.path.basename(fp)
        )

        shutil.copyfile(fp, dst)

        logger.info(f"Staged for DPS: {dst}")

        staged.append(dst)

    return staged


# =============================================================================
# UPLOAD TO S3
# =============================================================================

def upload_outputs_to_s3(output_files, mgrs_tile, date):

    logger.info("Uploading outputs to S3")

    s3 = boto3.client("s3")

    uploaded = []

    for fp in output_files:

        key = (
            f"{S3_PREFIX}/"
            f"{mgrs_tile}_{date}/"
            f"{os.path.basename(fp)}"
        )

        logger.info(f"Uploading s3://{S3_BUCKET}/{key}")

        s3.upload_file(
            fp,
            S3_BUCKET,
            key
        )

        uploaded.append(f"s3://{S3_BUCKET}/{key}")

    return uploaded

def upload_all_outputs_to_s3(mgrs_tile, date):

    logger.info("Uploading outputs to S3")

    s3 = boto3.client("s3")

    uploaded = []

    # Create search pattern for files like: *18TWN*20231005*.tif
    julian_date = datetime.strptime(date,"%Y-%m-%d").strftime("%Y%j")
    search_pattern = os.path.join(OUTPUT_DIR, f"*{mgrs_tile}*{julian_date}*.tif")
    # Find files
    tif_files = glob.glob(search_pattern)
                
    for fp in tif_files:
        key = (
            f"{S3_PREFIX}/"
            f"{mgrs_tile}_{date}/"
            f"{os.path.basename(fp)}"
        )

        logger.info(f"Uploading s3://{S3_BUCKET}/{key}")

        s3.upload_file(
            fp,
            S3_BUCKET,
            key
        )

        uploaded.append(f"s3://{S3_BUCKET}/{key}")

    return uploaded


def upload_to_s3(local_file, mgrs_tile, date):
    s3 = boto3.client("s3")
    key = (
        f"{S3_PREFIX}/"
        f"{mgrs_tile}_{date}/"
        f"{os.path.basename(local_file)}"
    )
    s3.upload_file(
        local_file,
        S3_BUCKET,
        key,
    )

    logger.info(f"Uploaded s3://{S3_BUCKET}/{key}")
# =============================================================================
# CLEANUP
# =============================================================================

def cleanup():

    logger.info("Cleaning temporary files")

    if os.path.exists(TMP_DIR):
        shutil.rmtree(TMP_DIR, ignore_errors=True)


# =============================================================================
# MAIN
# =============================================================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mgrs_tile",
        required=True,
        help="MGRS tile"
    )

    parser.add_argument(
        "--date",
        required=True,
        help="Acquisition date YYYY-MM-DD"
    )

    args = parser.parse_args()

    mgrs_tile = args.mgrs_tile
    date = args.date
    
    logger, log_file = setup_logger(
        mgrs_tile,
        date
    )

    logger.info("=" * 60)
    logger.info(f"START PROCESSING {mgrs_tile} {date}")
    logger.info("=" * 60)

    try:

        #
        # Configure MAAP requester-pays
        #
        maap, aws_session = configure_requester_pays()

        #
        # Download HLS reference granule
        #
        hls_granules = download_s30_granule(mgrs_tile, date)

        sorted_hls = sorted(hls_granules, key=lambda x: os.path.basename(x))
        
        # Filter out paths containing "B10"
        filtered_hls = [path for path in sorted_hls if "B10" not in path.name]
        
        # #
        # # Run Sentinel-2 -> HLS workflow
        # #
        
        output_sr_files = sentinel_sr_granule(
            mgrs_tile,
            date
        )


        stats_sr = compare_sr(output_sr_files, filtered_hls, mgrs_tile, date)
        stats_clear_sr = compare_clear_sr(output_sr_files, filtered_hls, mgrs_tile, date)
        
        # #
        # # Stage outputs for DPS collection
        # #
        # #
        # # Upload to S3
        # #
        upload_to_s3(stats_sr, mgrs_tile, date)
        upload_to_s3(stats_clear_sr, mgrs_tile, date)
        uploaded = upload_all_outputs_to_s3(
            mgrs_tile,
            date
        )
        logger.info("Uploaded outputs:")
        for u in uploaded:
            logger.info(u)
        logger.info("PROCESSING COMPLETE")        
        upload_to_s3(log_file, mgrs_tile, date)
        
        
    except Exception as e:

        logger.exception("PROCESSING FAILED")
        try:
            upload_to_s3(log_file, mgrs_tile, date)
        except Exception:
            pass
        
        cleanup()

        sys.exit(1)

    cleanup()


# =============================================================================
# ENTRY
# =============================================================================

if __name__ == "__main__":
    main()
    


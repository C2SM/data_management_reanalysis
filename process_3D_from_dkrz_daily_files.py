#!/usr/bin/env python

# -------------------------------------------------
# Getting libraries and utilities
# -------------------------------------------------
import json
import logging
import os
import sys
import subprocess
import argparse
from datetime import datetime
from cdo import Cdo

import xarray as xr

from functions.file_util import parse_args, read_era5_info
from functions.read_config import read_yaml_config
from functions.general_functions import *

BIN_DIR = os.path.dirname(sys.executable)

cdo_path = os.path.join(BIN_DIR, "cdo")
cdo = Cdo(cdo=cdo_path)

ncatted_path = os.path.join(BIN_DIR, "ncatted")

def convert_cc(cc_outfile, workdir, era5_info, year, month):
    try:
        cdo.mulc(100, input=cc_outfile, output=f"{workdir}/{era5_info['short_name']}_era5_{year}{month}_mulc.nc", options="-b F64")
    except RuntimeError as e:
        logger.error(f"CDO execution failed!")
        logger.error(f"Error details: {e}")

    # remove incoming file to be overwritten with unit conversion file
    try:
        cmd = [
            "rm",
            f"{cc_outfile}"
        ]
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
    except subprocess.CalledProcessError as e:
        logger.error(f"Command failed with return code {e.returncode}")
        logger.error(f"Standard output:\n{e.stdout}")

    try:
        cmd = [
            ncatted_path,
            "-a", f'units,{era5_info["short_name"]},m,c,"{era5_info["cmip_unit"]}"',
            f"{workdir}/{era5_info['short_name']}_era5_{year}{month}_mulc.nc",
            f"{cc_outfile}"
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Command failed with return code {e.returncode}")
        print(f"Error message: {e.stderr}")
        sys.exit(1)

    return cc_outfile


def convert_q(q_outfile, workdir, era5_info, year, month):

    try:
        cmd = [
            ncatted_path,
            "-a", f'units,{era5_info["short_name"]},m,c,"{era5_info["cmip_unit"]}"',
            f"{q_outfile}"
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Command failed with return code {e.returncode}")
        print(f"Error message: {e.stderr}")
        sys.exit(1)

    return q_outfile

# -------------------------------------------------


def main():
    logger.info("Starting main function.")
    logger.info(f"CDO version: {cdo.version()} ({cdo_path})")
    logger.info(f"NCO version: {get_nco_version()} ({BIN_DIR})")

    # -------------------------------------------------
    # Parse command line input
    # -------------------------------------------------
    args = parse_args()

    configname = args.configname
    var = args.varname

    # -------------------------------------------------
    # Define logfile and logger
    # -------------------------------------------------
    seconds = time.time()
    local_time = time.localtime(seconds)
    # Name the logfile after date, configname, var
    LOG_FILENAME = (
        f"logfiles/logging_ERA5_dkrz_pl_daily"
        f"_{local_time.tm_year}{local_time.tm_mon}"
        f"{local_time.tm_mday}{local_time.tm_hour}{local_time.tm_min}_{var}"
        f".out"
    )

    logging.basicConfig(
        filename=LOG_FILENAME,
        filemode="w",
        format="%(asctime)s | %(levelname)s : %(message)s",
        level=logging.INFO,
    )
    logger = logging.getLogger(__name__)


    logger.info(f"Config name is: {configname}")
    logger.info(f"Variable name is: {var}")

    # -------------------------------------------------
    # Read config
    # -------------------------------------------------
    config = read_yaml_config(configname)
    logger.info(f"Read configuration as {config}")

    store = config['dataset']['store']
    dataname = config['dataset']['name'].lower()

    # variable to be processed
    freq = config['variables']['freq']
    family = config['variables']['family']
    level = config['variables']['level']
    print(f"Variable to be processed: {var}")

    # configured paths
    origin = config['paths']['origin']
    download_path = config['paths']['download']
    work_all_path = config['paths']['work']
    proc_path = config['paths']['proc']
    work_path = f"{work_all_path}/{var}/"
    grib_path = f"{download_path}/{var}/"

    # time span to download and process
    startyr = config['time']['startyr']
    endyr = config['time']['endyr']

    # months is optional, can be one month or list of months
    try:
        c_months = config['time']['months']
        months = convert_month_list(c_months)

        all_months = False
    except KeyError:
        months = ["01", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11", "12"]
        all_months = True
    print(f"Months to be processed: {months}")

    # overwrite files? if True reprocess even if already existing, if False skip processing if file already exists
    overwrite = config['flags']['overwrite']

    # -------------------------------------------------
    # Create directories if do not exist yet
    # -------------------------------------------------
    os.makedirs(work_path, exist_ok=True)
    os.makedirs(proc_path, exist_ok=True)

    # -------------------------------------------------
    # read ERA5_variables.json
    # -------------------------------------------------
    era5_info = read_era5_info(var)
    logger.info("ERA5 variable info red from json file.")
    logger.info(f'longname: {era5_info["long_name"]},')
    logger.info(f'unit: {era5_info["unit"]},')
    logger.info(f'oldname: {era5_info["param"]},')
    logger.info(f'cmipname: {era5_info["cmip_name"]},')
    logger.info(f'cmipunit: {era5_info["cmip_unit"]}.')

    # -------------------------------------------------
    # Process data year by year and month by month
    # -------------------------------------------------
    for year in range(startyr, endyr + 1):
        logger.info(f"Processing year {year}.")

        if store == 'dkrz':
            download_file = download_data_dkrz(
                freq=freq, era5_info=era5_info, origin=origin, iac_path=grib_path, year=year, months=months, all_months=all_months, family=family, level=level)
            download_success = f"Data download successful!"
        else:
            download_success = f"Warning, download from store {store} not implemented."
        logger.info(download_success)
        print(download_file)

        proc_archive = f'{proc_path}/{era5_info["cmip_name"]}/day/native/{year}'
        os.makedirs(proc_archive, exist_ok=True)

        for month in months:
            grib_file = download_file.replace("MM", f"{month}")
            outfile = (
                f'{proc_archive}/{era5_info["cmip_name"]}_day_{dataname}_{year}{month}.nc'
            )
            if os.path.isfile(outfile) and not overwrite:
                logger.info(
                    f"File {outfile} already exists and overwrite is set to False. Skipping processing for this file."
                )
                continue
            else:
                tmp_outfile = convert_netcdf_add_era5_info(
                    grib_file, work_path, era5_info, dataname, year, month
                )

                # check if unit needs to be changed from era5 variable to cmip variable
                if era5_info["unit"] != era5_info["cmip_unit"]:
                    if var == "cc":
                        logger.info(
                            f'Unit for cc needs to be changed from {era5_info["unit"]} to {era5_info["cmip_unit"]}.'
                        )
                        tmp_outfile = convert_cc(
                            tmp_outfile, work_path, era5_info, year, month
                        )
                    elif var == "q":
                        logger.info(
                            f'Unit for q needs to be changed from {era5_info["unit"]} to {era5_info["cmip_unit"]}.'
                            f'Units are equivalent, but unit needs to be changed to be compliant with CMIP standards.'
                        )
                        tmp_outfile = convert_q(
                            tmp_outfile, work_path, era5_info, year, month
                        )
                    else:
                        logger.error(
                            f"Conversion of unit for variable {var} is not implemented!"
                        )
                        sys.exit(1)

                outfile_name = convert_era5_to_cmip_plev(
                    tmp_outfile, outfile, work_path, era5_info, year, month, config['chunking']['lat_chk'], config['chunking']['lon_chk']
                )
                assert outfile_name == outfile, f"Output file name {outfile_name} does not match expected file name {outfile}."

                if not os.path.isfile(outfile_name) or os.path.getsize(outfile_name) == 0:
                    logger.error(f"Output file {outfile_name} was not created successfully.")
                    sys.exit(1)
                else:
                    logger.info(f"File {outfile_name} written successfully.")


                # calculate monthly mean
                outfile_mon = calc_mon_mean(proc_archive, outfile_name)
                if not os.path.isfile(outfile_mon) or os.path.getsize(outfile_mon) == 0:
                    logger.error(f"Output file {outfile_mon} not created successfully.")
                    sys.exit(1)
                else:
                    logger.info(f"File {outfile_mon} written.")

        # -------------------------------------------------
        # Clean up
        # -------------------------------------------------
        os.system(f"rm {work_path}/{var}_*")
    os.system(f'rm {grib_path}/*')


if __name__ == "__main__":
    main()

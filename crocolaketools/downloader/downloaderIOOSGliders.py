#!/usr/bin/env python3

## @file downloaderIOOSGliders.py
#
# Downloader for IOOS Glider DAC datasets from ERDDAP.
#
# Inherits directly from DownloaderERDDAP
#
## @author Mahi Sarwar Anol <anol.mahi@gmail.com>
#
## @date Sunday 26 June, 2026

################################################################################################
import logging

from crocolaketools.downloader.downloaderERDDAP import DownloaderERDDAP
from crocolaketools.utils.logger_configurator import configure_logging

_DELAYED_SUFFIX = "-delayed"
_LOG_FILE = "ioos_gliders_download.log"

IOOS_GLIDERS_SERVER_URL = "https://gliders.ioos.us/erddap"

# Full list of variables to request from ERDDAP.
# ref: https://crocolakedocs.readthedocs.io/en/latest/crocolake.html#crocolake-s-conventions
# These  variables were selected from avaiable variables in erddap server till date (7-7-26)
# Look at the variable_frequency.json refered to at PR #50,
# (https://github.com/boom-lab/crocolaketools/pull/50)
# Each line lists the source names of one CrocoLake variable; alternate
# names include Slocum internal (sci_*), Aanderaa Optode, RBR and WET Labs
# sensor names.
GLIDER_VARIABLES = (
    # *--- PARAM flags <PARAM> ---*
    # --- Navigation / metadata ---
    "latitude longitude precise_lat precise_lon depth pressure time precise_time "
    "profile_id trajectory wmo_id instrument_ctd u v lat_uv lon_uv time_uv "
    # --- PHY --- TEMP, PSAL
    "temperature salinity conductivity density "
    # --- BGC ---
    # DOXY - dissolved oxygen
    "dissolved_oxygen oxy4_oxygen oxygen oxygen_concentration oxy3835_wphase_oxygen "
    "sci_oxy4_oxygen oxy3835_oxygen sci_oxy3835_oxygen sci_oxy4330f_oxygen sci_rinkoII_DO "
    # BBP470, BBP532, BBP700 - particle backscattering
    "beta_470nm backscatter_470 optical_backscatter_470 "
    "beta_532nm backscatter_532 backscatter532 "
    "backscatter beta_700nm backscatter_700 optical_backscatter_700 VBSC backscatter700 "
    # TURBIDITY (sci_c3sfl_turbidty: typo variant in source data)
    "turbidity sci_c3sfl_turbidity sci_c3sfl_turbidty "
    # CHLA, CDOM, PH_IN_SITU_TOTAL
    "chlorophyll chlorophyll_a fluorescence sci_c3sfl_chlorophyll CPHL "
    "CDOM cdom sci_flbbcd_cdom_units pH pHtot "
    # DOWN_IRRADIANCE
    # OCR-504: channels 1-4 map to 380/412/443/490 nm (info source google)
    # OCR-507: channels 1-7, wavelength varies by instrument configuration
    "sci_ocr504I_irrad1 sci_ocr504I_irrad2 sci_ocr504I_irrad3 sci_ocr504I_irrad4 "
    "sci_ocr507i_irrad1 sci_ocr507i_irrad2 sci_ocr507i_irrad3 sci_ocr507i_irrad4 "
    # UP_RADIANCE; OCR-504R: channels 1-4 map to 380/412/443/490 nm
    "sci_ocr504R_rad1 sci_ocr504R_rad2 sci_ocr504R_rad3 sci_ocr504R_rad4 "
    # DOWNWELLING_PAR
    "PAR bsipar_par sci_bsipar_par sci_FIRe_par par sci_whpar_par sci_satpar_par "
    # TOT_ALKALINITY, NITRATE (sci_suna_nitrate_*: raw SUNA sensor, µmol/L, mg/L)
    "total_alkalinity "
    "nitrate sci_suna_nitrate_um sci_suna_nitrate_mg suna_nitrate_concentration "
    # Not added (absent from the IOOS glider catalogue):
    # BISULFIDE, TCO2, SILICATE, PHOSPHATE, CCL4, SF6, CFC11/12/113,
    # DOWN_IRRADIANCE555, UP_RADIANCE555.
    # ------------------------------------------------------------------------
    # *--- QC flags <PARAM>_QC ---*
    # Navigation / metadata QC
    "depth_qc pressure_qc time_qc lat_qc lon_qc u_qc v_qc lat_uv_qc lon_uv_qc "
    "time_uv_qc profile_time_qc profile_lat_qc profile_lon_qc "
    # PHY QC
    "temperature_qc salinity_qc conductivity_qc density_qc "
    # DOXY, BBP470, BBP532, BBP700, CHLA, CDOM, PH_IN_SITU_TOTAL, PAR, NITRATE QC
    "dissolved_oxygen_qc oxygen_qc doxy_qc DO_qc optical_backscatter_470_qc "
    "backscatter532_qc backscatter_qc optical_backscatter_700_qc backscatter700_qc "
    "chlorophyll_a_qc chlorophyll_qc fluorescence_qc cdom_qc CDOM_qc pHtot_qc "
    "par_qc nitrate_qc"
).split()


class DownloaderIOOSGliders(DownloaderERDDAP):
    """
    Download IOOS Glider DAC delayed-mode datasets from ERDDAP.

    To add a downloader for another IOOS ERDDAP source (e.g. ATN),
    we need to create a new subclass of DownloaderERDDAP and set its own
    SERVER_URL, variable list, and _request_variables().
    """

    SERVER_URL: str = IOOS_GLIDERS_SERVER_URL

    def __init__(self, config: dict = None):
        config = {} if config is None else config
        config.setdefault("db", "IOOS_GLIDERS")
        config.setdefault("db_type", "PHY")
        super().__init__(config)
        configure_logging(_LOG_FILE)
        self.delayed_only = config.get("delayed_only", True)

    def _request_variables(self, dataset_id: str) -> list:
        """
        The GLIDER_VARIABLES that the dataset carries, according to the
        ERDDAP info endpoint; this prevents 400 errors on datasets that
        lack some of them. Falls back to the full GLIDER_VARIABLES list if
        the info call fails (ERDDAP may then 400 on missing variables).
        """
        available = self.get_dataset_variables(dataset_id)
        requested = [v for v in GLIDER_VARIABLES if v in available]
        if available and not requested:
            logging.warning(
                "%s: no GLIDER_VARIABLES overlap with dataset variables - "
                "falling back to full list.",
                dataset_id,
            )
        return requested or GLIDER_VARIABLES

    def _filter_datasets(self, dataset_ids: list) -> list:
        """Keep only delayed-mode dataset IDs (ending with '-delayed')."""
        if not self.delayed_only:
            return dataset_ids
        return [d for d in dataset_ids if d.endswith(_DELAYED_SUFFIX)]

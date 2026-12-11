#!/usr/bin/env python3

## @file db_params.py
#
## Adapted by @author Kalea Holdren <kalea.holdren@whoi.edu>
## Adapted by @author Mahi Sarwar Anol <anol.mahi@gmail.com>
#
## Everything is Adapted from params.py in crocolakeloader (https://github.com/boom-lab/crocolakeloader.git)
#  Originally written by @author enrico <enrico.milanese@whoi.edu>
#
## @date Monday 4 August 2026

##########################################################################
#
# Module containing the `params` dict (per-database parameter lists and
# rename maps). Moved out of params.py (see boom-lab/crocolaketools#52).
#
# The CrocoLake and Argo lists follow a regular pattern (each variable with
# its _QC, _ERROR, ... columns) and are generated with _vars(). The tables of
# each source database are written out in full: when adding a new database,
# copy one of them (e.g. SPOTS) and edit it.


def _vars(names, suffixes):
    """Each variable in the whitespace-separated names, followed by itself
    with each suffix appended, e.g. _vars("PRES TEMP", "_QC") gives
    ["PRES", "PRES_QC", "TEMP", "TEMP_QC"]"""
    return [v + sfx for v in names.split() for sfx in [""] + suffixes.split()]


_IRR = " ".join(
    f"{d}_IRRADIANCE{w}" for d in ("DOWN", "UP") for w in ("", 380, 412, 443, 490, 555)
)
_BGC_ARGO = (
    "DOXY BBP BBP470 BBP532 BBP700 TURBIDITY CP CP660 CHLA CDOM NITRATE BISULFIDE "
    "PH_IN_SITU_TOTAL " + _IRR + " DOWNWELLING_PAR"
)
_BGC_OTHER = "SILICATE PHOSPHATE TCO2 TOT_ALKALINITY CFC11 CFC12 CFC113 CCL4 SF6"
_CROCO_HDR = "DB_NAME PLATFORM_NUMBER CYCLE_NUMBER DATA_MODE DATE_UPDATE LATITUDE LONGITUDE JULD DEPTH"
_CROCO_HDR_BGC = _CROCO_HDR.replace(" DATA_MODE", "")
_ADJ = "_QC _ADJUSTED _ADJUSTED_QC _ADJUSTED_ERROR"

params = {}

# ------------------------------------------------------------------------------#
# CROCOLAKE
#
# standardized names for merged database
#
# _QC dictionary contains a reduced set of parameters and is used for CrocoLake's
# QC-ed only version; ideally, this is always the target dictionary to use
#
# _ALL dictionary contains all parameters and is used for CrocoLake's full
# version; ideally, this is needed only for Argo data (and maybe not at all, see
# Argo dictionaries later in file)
#
params["CROCOLAKE_PHY_QC"] = _CROCO_HDR.split() + _vars("PRES TEMP PSAL", "_QC _ERROR")
params["CROCOLAKE_PHY_ALL"] = _CROCO_HDR.split() + _vars("PRES TEMP PSAL", _ADJ)
params["CROCOLAKE_BGC_QC"] = _CROCO_HDR_BGC.split() + _vars(
    "PRES TEMP PSAL " + _BGC_ARGO + " " + _BGC_OTHER, "_QC _ERROR _DATA_MODE"
)
params["CROCOLAKE_BGC_ALL"] = (
    _CROCO_HDR_BGC.split()
    + _vars("PRES TEMP PSAL " + _BGC_ARGO, _ADJ + " _DATA_MODE")
    + _vars(_BGC_OTHER, "_QC _ERROR _DATA_MODE")
)

# ------------------------------------------------------------------------------#
# GLODAP
#
# original names of parameters to keep

params["GLODAP"] = [
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "latitude",
    "longitude",
    "pressure",
    "temperature",
    "salinity",
    "oxygen",
    "nitrate",
    "silicate",
    "phosphate",
    "tco2",
    "talk",
    "phtsinsitutp",
    "cfc11",
    "cfc12",
    "cfc113",
    "ccl4",
    "sf6",
    "chla",
]

#
# dict for renaming parameters to crocolake names
#
params["GLODAP2CROCOLAKE"] = {
    "expocode": "PLATFORM_NUMBER",
    "latitude": "LATITUDE",
    "longitude": "LONGITUDE",
    "pressure": "PRES",
    "temperature": "TEMP",
    "salinity": "PSAL",
    "oxygen": "DOXY",
    "nitrate": "NITRATE",
    "silicate": "SILICATE",
    "phosphate": "PHOSPHATE",
    "tco2": "TCO2",
    "talk": "TOT_ALKALINITY",
    "phtsinsitutp": "PH_IN_SITU_TOTAL",
    "cfc11": "CFC11",
    "cfc12": "CFC12",
    "cfc113": "CFC113",
    "ccl4": "CCL4",
    "sf6": "SF6",
    "chla": "CHLA",
    "salinityf": "PSAL_QC",
    "oxygenf": "DOXY_QC",
    "nitratef": "NITRATE_QC",
    "silicatef": "SILICATE_QC",
    "phosphatef": "PHOSPHATE_QC",
    "tco2f": "TCO2_QC",
    "talkf": "TOT_ALKALINITY_QC",
    "phtsinsitutpf": "PH_IN_SITU_TOTAL_QC",
    "cfc11f": "CFC11_QC",
    "cfc12f": "CFC12_QC",
    "cfc113f": "CFC113_QC",
    "ccl4f": "CCL4_QC",
    "sf6f": "SF6_QC",
    "chlaf": "CHLA_QC",
    "profile_nb": "CYCLE_NUMBER",  # temporary name for profile ID, this is
    # created in the converter, it is not in the
    # original csv file
    "date_update": "DATE_UPDATE",  # temporary name for date update
}

# ------------------------------------------------------------------------------#
# Spray Gliders
#
# original names of parameters to keep

params["SprayGliders"] = [
    "depth",
    "profile",
    "lat",
    "lon",
    "time",
    "mission_name",
    "mission",
    "salinity",
    "sal",
    "temperature",
    "temp",
    "chlorophyll_a",
    "doxy",
]

#
# dict for renaming parameters to crocolake names
#
params["SprayGliders2CROCOLAKE"] = {
    "mission": "PLATFORM_NUMBER",
    "profile": "CYCLE_NUMBER",
    "depth": "DEPTH",
    "lat": "LATITUDE",
    "lon": "LONGITUDE",
    "temperature": "TEMP",
    "temp": "TEMP",
    "salinity": "PSAL",
    "sal": "PSAL",
    "time": "JULD",
    "chlorophyll_a": "CHLA",
    "doxy": "DOXY",
    "date_update": "DATE_UPDATE",  # temporary name for date update
}

params["CROCOLAKE2SprayGliders"] = {
    v: k for k, v in params["SprayGliders2CROCOLAKE"].items()
}

# ------------------------------------------------------------------------------#
# CPR (Continuous Plankton Recorder)
#
# original names of parameters to keep

params["CPR"] = [
    "SampleId",
    "Latitude",
    "Longitude",
    "MidPoint_Date_UTC",
    "Year",
    "Month",
    "Day",
    "Hour",
]

#
# dict for renaming parameters to crocolake names
#
params["CPR2CROCOLAKE"] = {
    "SampleId": "PLATFORM_NUMBER",
    "Latitude": "LATITUDE",
    "Longitude": "LONGITUDE",
    "MidPoint_Date_UTC": "JULD",
}


# ------------------------------------------------------------------------------#
# Saildrones
#
# original names of parameters to keep
#
params["Saildrones"] = [
    "wmo_id",
    "latitude",
    "longitude",
    "time",
    "TEMP_SBE37_MEAN",
    "TEMP_CTD_MEAN",
    "TEMP_CTD_RBR_MEAN",
    "TEMP_DEPTH_HALFMETER_MEAN",
    "SAL_SBE37_MEAN",
    "SAL_RBR_MEAN",
    "SAL_MEAN",
    "O2_CONC_SBE37_MEAN",
    "O2_CONC_MEAN",
    "O2_CONC_UNCOR_MEAN",
    "O2_RBR_CONC_MEAN",
    "O2_CONC_RBR_MEAN",
    "O2_AANDERAA_CONC_UNCOR_MEAN",
    "O2_CONC_AANDERAA_MEAN",
    "CHLOR_WETLABS_MEAN",
    "CHLOR_RBR_MEAN",
    "CHLOR_MEAN",
    "CDOM_MEAN",
    "BKSCT_RED_MEAN",
    "TEMP_SBE37_STDDEV",
    "TEMP_CTD_STDDEV",
    "TEMP_CTD_RBR_STDDEV",
    "TEMP_DEPTH_HALFMETER_STDDEV",
    "SAL_SBE37_STDDEV",
    "SAL_RBR_STDDEV",
    "SAL_STDDEV",
    "O2_CONC_SBE37_STDDEV",
    "O2_CONC_STDDEV",
    "O2_CONC_UNCOR_STDDEV",
    "O2_RBR_CONC_STDDEV",
    "O2_CONC_RBR_STDDEV",
    "O2_AANDERAA_CONC_UNCOR_STDDEV",
    "O2_CONC_AANDERAA_STDDEV",
    "CHLOR_WETLABS_STDDEV",
    "CHLOR_RBR_STDDEV",
    "CHLOR_STDDEV",
    "CDOM_STDDEV",
    "BKSCT_RED_STDDEV",
]

#
# dict for renaming parameters to crocolake names
#
params["Saildrones2CROCOLAKE"] = {
    "wmo_id": "PLATFORM_NUMBER",
    "latitude": "LATITUDE",
    "longitude": "LONGITUDE",
    "time": "JULD",
    "depth": "DEPTH",
    "TEMP_CTD_MEAN": "TEMP",
    "TEMP_CTD_RBR_MEAN": "TEMP",
    "TEMP_SBE37_MEAN": "TEMP",
    "TEMP_DEPTH_HALFMETER_MEAN": "TEMP",
    "SAL_SBE37_MEAN": "PSAL",
    "SAL_RBR_MEAN": "PSAL",
    "SAL_MEAN": "PSAL",
    "O2_CONC_SBE37_MEAN": "DOXY",
    "O2_CONC_MEAN": "DOXY",
    "O2_CONC_UNCOR_MEAN": "DOXY",
    "O2_RBR_CONC_MEAN": "DOXY",
    "O2_CONC_RBR_MEAN": "DOXY",
    "O2_AANDERAA_CONC_UNCOR_MEAN": "DOXY",
    "O2_CONC_AANDERAA_MEAN": "DOXY",
    "CHLOR_WETLABS_MEAN": "CHLA",
    "CHLOR_RBR_MEAN": "CHLA",
    "CHLOR_MEAN": "CHLA",
    "CDOM_MEAN": "CDOM",
    "BKSCT_RED_MEAN": "BBP700",
    "TEMP_SBE37_STDDEV": "TEMP_ERROR",
    "TEMP_DEPTH_HALFMETER_STDDEV": "TEMP_ERROR",
    "TEMP_CTD_STDDEV": "TEMP_ERROR",
    "TEMP_CTD_RBR_STDDEV": "TEMP_ERROR",
    "SAL_SBE37_STDDEV": "PSAL_ERROR",
    "SAL_RBR_STDDEV": "PSAL_ERROR",
    "SAL_STDDEV": "PSAL_ERROR",
    "O2_CONC_SBE37_STDDEV": "DOXY_ERROR",
    "O2_CONC_STDDEV": "DOXY_ERROR",
    "O2_CONC_UNCOR_STDDEV": "DOXY_ERROR",
    "O2_RBR_CONC_STDDEV": "DOXY_ERROR",
    "O2_CONC_RBR_STDDEV": "DOXY_ERROR",
    "O2_AANDERAA_CONC_UNCOR_STDDEV": "DOXY_ERROR",
    "O2_CONC_AANDERAA_STDDEV": "DOXY_ERROR",
    "CHLOR_WETLABS_STDDEV": "CHLA_ERROR",
    "CHLOR_RBR_STDDEV": "CHLA_ERROR",
    "CHLOR_STDDEV": "CHLA_ERROR",
    "CDOM_STDDEV": "CDOM_ERROR",
    "BKSCT_RED_STDDEV": "BBP700_ERROR",
}

params["CROCOLAKE2Saildrones"] = {
    v: k for k, v in params["Saildrones2CROCOLAKE"].items()
}

#
# Saildrones data doesn't include a dedicated depth variable.
# depths are inferred from metadata associated with specific sensor variables.
#

params["Saildrones_depth_map"] = {
    "TEMP_CTD_MEAN": 0.6,
    "TEMP_CTD_RBR_MEAN": 0.53,
    "TEMP_SBE37_MEAN": 1.7,
    "TEMP_DEPTH_HALFMETER_MEAN": 0.5,
    "O2_CONC_MEAN": 0.6,
    "O2_RBR_CONC_MEAN": 0.53,
    "O2_CONC_RBR_MEAN": 0.53,
    "O2_CONC_SBE37_MEAN": 1.7,
    "O2_CONC_UNCOR_MEAN": 0.6,
    "O2_AANDERAA_CONC_UNCOR_MEAN": 0.6,
    "O2_CONC_AANDERAA_MEAN": 0.6,
    "SAL_MEAN": 0.6,
    "SAL_RBR_MEAN": 0.53,
    "SAL_SBE37_MEAN": 1.7,
    "CHLOR_MEAN": 0.25,
    "CHLOR_RBR_MEAN": 0.53,
    "CHLOR_WETLABS_MEAN": 1.9,
    "CDOM_MEAN": 1.9,
    "BKSCT_RED_MEAN": 1.9,
}

# Add corresponding _STDDEV variables with same depths
params["Saildrones_depth_map"].update(
    {
        k.replace("_MEAN", "_STDDEV"): v
        for k, v in params["Saildrones_depth_map"].items()
        if "_MEAN" in k
    }
)

# ------------------------------------------------------------------------------#
# OleanderXBT
#
# original names of parameters to keep
#

params["OleanderXBT"] = [
    "trajectory",
    "profile",
    "latitude",
    "longitude",
    "time",
    "depth",
    "temp",
]

#
# dict for renaming parameters to crocolake names
#
params["OleanderXBT2CROCOLAKE"] = {
    "trajectory": "PLATFORM_NUMBER",
    "profile": "CYCLE_NUMBER",
    "latitude": "LATITUDE",
    "longitude": "LONGITUDE",
    "time": "JULD",
    "depth": "DEPTH",
    "temp": "TEMP",
}

params["CROCOLAKE2OleanderXBT"] = {
    v: k for k, v in params["OleanderXBT2CROCOLAKE"].items()
}

# ------------------------------------------------------------------------------#
# SPOTS
#
# original names of parameters to keep

params["SPOTS"] = [
    "TimeSeriesSite",
    "DATE",
    "TIME",
    "LATITUDE",
    "LONGITUDE",
    "CTDPRS",
    "CTDTMP",
    "CTDSAL",
    "SALNTY",
    "OXYGEN",
    "NITRAT",
    "PHSPHT",
    "SILCAT",
    "ALKALI",
    "PH_TOT",
    "SALNTY_P",
    "SALNTY_A",
    "SALNTY_FLAG_W",
    "CTDSAL_FLAG_W",
    "OXYGEN_P",
    "OXYGEN_A",
    "OXYGEN_FLAG_W",
    "NITRAT_P",
    "NITRAT_A",
    "NITRAT_FLAG_W",
    "PHSPHT_P",
    "PHSPHT_A",
    "PHSPHT_FLAG_W",
    "SILCAT_P",
    "SILCAT_A",
    "SILCAT_FLAG_W",
    "ALKALI_P",
    "ALKALI_A",
    "ALKALI_FLAG_W",
    "PH_TOT_P",
    "PH_TOT_A",
    "PH_TOT_FLAG_W",
]

#
# dict for renaming parameters to crocolake names
#
params["SPOTS2CROCOLAKE"] = {
    "TimeSeriesSite": "PLATFORM_NUMBER",
    "LATITUDE": "LATITUDE",
    "LONGITUDE": "LONGITUDE",
    "CTDPRS": "PRES",
    "CTDTMP": "TEMP",
    "PSAL": "PSAL",
    "OXYGEN": "DOXY",
    "NITRAT": "NITRATE",
    "SILCAT": "SILICATE",
    "PHSPHT": "PHOSPHATE",
    "ALKALI": "TOT_ALKALINITY",
    "PH_TOT": "PH_IN_SITU_TOTAL",
    "PSAL_QC": "PSAL_QC",
    "OXYGEN_FLAG_W": "DOXY_QC",
    "NITRAT_FLAG_W": "NITRATE_QC",
    "SILCAT_FLAG_W": "SILICATE_QC",
    "PHSPHT_FLAG_W": "PHOSPHATE_QC",
    "ALKALI_FLAG_W": "TOT_ALKALINITY_QC",
    "PH_TOT_FLAG_W": "PH_IN_SITU_TOTAL_QC",
    "PSAL_ERROR": "PSAL_ERROR",
    "OXYGEN_ERROR": "DOXY_ERROR",
    "NITRAT_ERROR": "NITRATE_ERROR",
    "SILCAT_ERROR": "SILICATE_ERROR",
    "PHSPHT_ERROR": "PHOSPHATE_ERROR",
    "ALKALI_ERROR": "TOT_ALKALINITY_ERROR",
    "PH_TOT_ERROR": "PH_IN_SITU_TOTAL_ERROR",
    "profile_nb": "CYCLE_NUMBER",  # temporary name for profile ID, this is
    # created in the converter, it is not in the
    # original csv file
    "date_update": "DATE_UPDATE",  # temporary name for date update
}

params["CROCOLAKE2SPOTS"] = {
    value: key for key, value in params["SPOTS2CROCOLAKE"].items()
}

# ------------------------------------------------------------------------------#
# Argo
#
# standardized names for Argo only databases, when converting from GDAC
_ARGO_HDR = (
    "PLATFORM_NUMBER N_PROF N_LEVELS CYCLE_NUMBER DIRECTION DATA_MODE DATE_UPDATE "
    "LATITUDE LONGITUDE POSITION_QC JULD JULD_QC"
)
params["ArgoPHY"] = _ARGO_HDR.split() + _vars("PRES TEMP PSAL", _ADJ)
params["ArgoBGC"] = (
    _ARGO_HDR.replace(" DATA_MODE", "").split()
    + _vars("PRES", _ADJ + " _DATA_MODE")
    + _vars(
        "TEMP PSAL " + _BGC_ARGO.replace("CHLA", "CHLA CHLA_FLUORESCENCE", 1),
        "_QC _dPRES _ADJUSTED _ADJUSTED_QC _ADJUSTED_ERROR _DATA_MODE",
    )
)

# dict for renaming parameters to crocolake names
params["Argo2CROCOLAKE"] = {k: k for k in params["ArgoPHY"]}
params["CROCOLAKE2Argo"] = dict(params["Argo2CROCOLAKE"])

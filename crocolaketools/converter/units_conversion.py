#!/usr/bin/env python3

## @file units_conversion.py
#
#  Shared unit conversion functions and registry
#
## ## @author David Nady <davidnady4yad@gmail.com>
#
## @date Fri 05 Sep 2025

##########################################################################
import gsw

##########################################################################


def micromol_L_to_micromol_kg(ddf, col):
    """Convert concentration from μmol/L to μmol/kg using seawater density.
    Requires columns 'ABS_SAL_COMPUTED' and 'CONSERVATIVE_TEMP_COMPUTED'
    (added if add_derived_vars=True).
    """

    required_cols = ["ABS_SAL_COMPUTED", "CONSERVATIVE_TEMP_COMPUTED"]
    missing = [c for c in required_cols if c not in ddf.columns]
    if missing:
        raise ValueError(
            f"Missing required columns for {col} conversion: {missing}"
            "Set add_derived_vars=True to enable unit conversion."
        )

    def convert_partition(df):
        df = df.copy()
        sigma0 = gsw.density.sigma0(*(df[c] for c in required_cols))
        df[col] = df[col] / (sigma0 / 1000 + 1)
        return df

    print(f"Converting {col} from μmol/L to μmol/kg")
    return ddf.map_partitions(convert_partition, meta=ddf._meta)


# ------------------------------------------------------------------------------#
# Conversion mapping dictionary; add new conversions here
conversion_map = {
    "micromol/L2micromol/kg": micromol_L_to_micromol_kg,
}

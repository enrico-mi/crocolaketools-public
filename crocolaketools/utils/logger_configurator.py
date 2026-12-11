#!/usr/bin/env python3
## @file logger_configurator.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Fri 02 May 2025

####################################################################################################
import logging


####################################################################################################
def configure_logging(log_file, debug=False):
    """Configure logging

    Arguments:
    log_file -- name for log file
    debug    -- activate or not debug level (which also logs line numbers)
    """
    lineno = "%(lineno)d - " if debug else ""
    logging.basicConfig(
        level=logging.DEBUG if debug else logging.INFO,
        format=f"%(asctime)s - %(levelname)s - {lineno}%(message)s",
        handlers=[logging.FileHandler(log_file, mode="w"), logging.StreamHandler()],
    )

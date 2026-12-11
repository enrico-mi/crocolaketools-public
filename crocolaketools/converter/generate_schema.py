#!/usr/bin/env python3

## @file generate_schemas.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Fri 04 Oct 2024

##########################################################################
import json
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
from crocolaketools import db_params
from crocolaketools.converter.converter import field_type

##########################################################################

ARGO_INTS = ["PLATFORM_NUMBER", "N_PROF", "N_LEVELS", "CYCLE_NUMBER"]


class generateSchema:
    """class generateSchema: methods to generate parquet schemas for different
    databases and different versions
    """

    def __init__(self, outdir=None, db=None):
        """Constructor

        Arguments:
        outdir     -- path to directory to output schema
        db         -- database type (PHY, BGC or None for both) to generate
                      schema for
        """

        self.outdir = Path("./schemas" if outdir is None else outdir)

        db = db.upper() if isinstance(db, str) else db
        if db not in ["PHY", "BGC", None]:
            raise ValueError("db must be PHY, BGC or None.")
        self.db = ["PHY", "BGC"] if db is None else [db]
        for db in self.db:
            self.generate_schema(db)
            self.save_schema()

    # ------------------------------------------------------------------------------#
    ## Save schema to file, with a human-readable json companion
    def save_schema(self):

        self.outdir.mkdir(parents=True, exist_ok=True)
        self.schema_fname = self.outdir / self.schema_name
        pq.write_metadata(self.schema, self.schema_fname)

        self.schema_json_fname = self.schema_fname.with_name(self.schema_name + ".json")
        columns = {field.name: str(field.type) for field in self.schema}
        with open(self.schema_json_fname, "w") as f:
            json.dump({"n_columns": len(columns), "columns": columns}, f, indent=2)
            f.write("\n")
        print("Schema(s) stored at " + str(self.schema_fname))

    # ------------------------------------------------------------------------------#
    ## Generate schema
    def generate_schema(self, db):

        self.schema = pa.schema(
            [
                pa.field(p, field_type(p, ARGO_INTS, pa.int64(), ["DIRECTION"]))
                for p in db_params.params["Argo" + db]
            ]
        )
        self.schema_name = "Argo" + db + "_schema.metadata"

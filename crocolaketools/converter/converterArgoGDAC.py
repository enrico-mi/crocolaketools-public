#!/usr/bin/env python3

## @file converterArgoGDAC.py
#
#
## @author Enrico Milanese <enrico.milanese@whoi.edu>
#
## @date Tue 11 Feb 2025

##########################################################################
import time
from pathlib import Path
from dask.distributed import Client
from crocolaketools.converter.converter import Converter
from crocolaketools.converter.dask_tools import daskTools
from crocolaketools.config import config_paths as cfgp
from crocolaketools.converter.generate_schema import generateSchema

##########################################################################

#: Files converted at a time when datasets.yaml does not say.
DEFAULT_CHUNK_SIZE = 1000


class ConverterArgoGDAC(Converter):
    """class ConverterArgoGDAC: methods to convert the Argo GDAC netCDF files
    to parquet; it is not instantiated, see convert_dask_tools
    """

    ## Convert series of argo files
    @staticmethod
    def convert_dask_tools(
        flists,
        metadata,
        db_names,
        outdir_parquet,
        schema_path,
        cluster_key=None,
        client=None,
        chunk_size=None,
    ):
        """Performs conversion by building compute graph and triggering
        operations; note that this conversion is quite different from the other
        converters because of the specificity of Argo's data (multiple files
        needing some sort of parallel processing)

        Arguments:
        flists         -- [PHY, BGC] lists of paths to files to convert
        metadata       -- [PHY, BGC] filtered GDAC index frames, each written to
                          <outdir_parquet>/metadata/Argo<db_type>_metadata.parquet;
                          one row per profile file considered, carrying its
                          path, date and date_update
        db_names       -- database types to convert (PHY and/or BGC)
        outdir_parquet -- destination directory for the parquet output
        schema_path    -- directory to write the generated schema to
        cluster_key    -- key in dask_cluster.yaml to size the client from
                          (default: ARGO-GDAC_<db_type>)
        client         -- an existing dask client to use instead of building
                          one; it is left running for the caller to close
        chunk_size     -- files converted at a time
                          (default: chunk_size in datasets.yaml, else 1000)
        """

        for db_name in db_names:
            start_time = time.time()
            db_name = db_name.upper()
            k = ["PHY", "BGC"].index(db_name)
            print("Converting " + db_name + " database...")
            schema_fname = generateSchema(outdir=schema_path, db=db_name).schema_fname

            db_key = "ARGO-GDAC_" + db_name
            chunk = chunk_size or cfgp.get_config_paths_db_dict(db_key).get(
                "chunk_size", DEFAULT_CHUNK_SIZE
            )

            if len(metadata[k]) > 0:
                fname = (
                    Path(outdir_parquet)
                    / "metadata"
                    / f"Argo{db_name}_metadata.parquet"
                )
                fname.parent.mkdir(parents=True, exist_ok=True)
                metadata[k].to_parquet(fname)

            active_client = client
            if client is None:
                cluster = cfgp.get_config_cluster_db_dict(cluster_key or db_key)
                print("Cluster settings for " + db_name + ": " + str(cluster))
                active_client = Client(**cluster)
            try:
                daskTools(
                    db_type=db_name,
                    out_dir=outdir_parquet,
                    flist=flists[k],
                    schema_path=schema_fname,
                    chunk=chunk,
                ).convert_to_parquet()
            finally:
                if client is None:
                    active_client.shutdown()

            elapsed_time = time.time() - start_time
            print("Time to convert " + db_name + " database: " + str(elapsed_time))

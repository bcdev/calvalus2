<!--
Copyright 2026 Brockmann Consult GmbH
-->

---
title: "Generating data cubes with Calvalus"
author: "Martin Böttcher, Brockmann Consult GmbH"
date: "2026-12-06"
toc: true
number-sections: true
section-levels: 2
---

## Introduction

This document describes how to generate and update xcube data cubes on Calvalus.

### Purpose and scope

Purpose of this document is to describe processing requests, configurations, and processor packages to generate and
update xcube data cubes.

### Overview

If a time series is produced on a Calvalus processing system it is reasonable to convert it into a data cube on Calvalus
as well. Calvalus can make use of the fact that the xcube format is an open convention based on zarr with some
additional constraints. Calvalus uses a writer available as SNAP extension to directly write the zarr format required by
xcube.

The xcube format

- first of all represents time series of multi-variable 2-D data on a common spatial grid, i.e. zarr variables with
  dimensions time, y, x or time, lat, lon
- has a convention for data pyramids that are represented by 6 levels of zarrs <name>.levels/0.zarr ... <name>
  .levels/5.zarr
- has a convention for an additional time-chunked zarr often called <name>-t-opt.zarr suitable for time series
  extraction

A cube can be plain or leveled, and it optionally has a time-chunked cube aside.

#### Cube generation

There are two use cases for cube generation:

- backlog: generation of a data cube from a time series of data available on the same grid (else, run l3-agg first)
- nrt: extension of a data cube with new time steps, e.g. by daily Level 3 products

The backlog case is controlled by two requests, one for generation and one for consolidation afterwards.
To generate a data cube on a distributed (S3) file system Calvalus can write all chunks of a data cube concurrently and
independent of each other. By providing each chunk file in its place in the zarr and by adding the metadata the cube is
complete. For the plain cube and the leveled cube, each input is converted into one time-1 chunk.

After the cube is complete the time variable contains many chunks, one for each time step. While this is correct, it is
not optimal for long cubes. A final consolidation step consolidates the time variable itself and writes it into a single
chunk. Note that after consolidation appending to the cube cannot use the approach to add a time slice without reading.

Generating an additional time-chunked cube is organised as a map-reduce job where the inputs are read by a mapper each.
The mappers stream the data to different reducers that collect the data for a chunk and write this chunk. All reading
and all writing can happen concurrently.

#### Cube extension

How to extend a cube depends on whether it is consolidated or not. If it is not consolidated then the approach used for
generating the initial cube can be used for the time slice to be added. The request will add chunks for the new data and
insert the time value in a chunk into the time variable. It will rewrite the metadata.

In the extension use case, a consolidated time variable does no longer allow the isolated addition of one time step.
Instead,

- the cube skeleton needs to be read,
- the data of a time step is added,
- and the added data and the updated time variable and metadata are written to the cube storage.

Extending the time chunked cube requires

- to read metadata, time variable, and the last temporal chunk unless the new time step starts a new one.
- The last chunk is uncompressed, extended by the new time step, and compressed again.
- The updated data chunks, time and metadata are written to storage.

To make sure that an interrupted update of a cube does no harm to the cube irrespectively when the interrupt happens a
careful partial backup of the updated data is required. An interrupt may have partially overwritten data and metadata,
but not completely. The cube is in an inconsistent state. This state can be detected during the next update attempt and
is automatically recovered from, if necessary repeatedly.

### Alternative approaches

The consolidation of the time variable is an important step for xcube performance as time is read repeatedly, and a
chunk size of 1 for the time variable itself results in long loading times.

To better support the daily nrt extension of data cubes we had suggested to add one more convention to xcube:

- A (plain) cube can be stored in two zarrs that are temporally adjacent. Up to a certain time the cube is consolidated.
  Later times are added to the second zarr with the more recent data that continues the cube. Daily additions are
  appended to the second zarr without the necessity to read anything. From time to time the cube is consolidated by
  moving data from one zarr to the other and by consolidating the time variable of the first zarr.
- Similarily, the time-chunked cube can use the daily extension zarr to access recent time steps that are not yet part
  of the time-chunked cube. This saves computational expensive decompression and compression during extension every day.
  The time chunks are usually complete years.

There is a tool zappend that solves a similar problem as the Calvalus way of appending to a cube. It has a lock
mechanism to avoid concurrent appends that would also prevent from appending to an inconsistent cube after an interrupt.
At the time of development of the Calvalus way it was not clear whether recovery from an inconsistent state is fully
automated.

The other reason zappend is not used is the massive parallel tranfer capabilities of s5cmd used in Calvalus. It speeds
up skeleton retrieval and storage of backup data considerably. It has not been tested though whether zappend has the
same speed.

### Document outline

After this introduction

- the reference part explains requests, processor desriptors, and processor packages for cube generation and extension
  with subsections on
    - initial cube generation
    - input table preparation
    - time variable consolidation
    - time-chunked cube generation
    - credentials handling
    - daily cube extension
    - daily time-chunked cube extension
- the application part explains how to migrate gen1-based cube extension workflows to the approach described here

## Reference part

This section explains requests, processor desriptors, and processor packages for cube generation and extension. 
Instead of abstract descriptions of request structures examples are used in most cases. They are more concrete, and the
generalisation should be straight-forward in most cases.

### Cube generation

This use case assumes that there is a time series dataset with one product item per time step in the target grid with
the variables that shall be converted into a cube. The time stamp is part of the metadata of each file such that SNAP is
able to detect that time. It is stored at some location in a (distributed) file system accessible by Calvalus.
              
#### Cube generation request

A preparatory step is to make an ordered list of the paths to the files of this dataset and assign a continuous frame
number to each of the paths. There is a tool to help creating this list as a separate file. This can be used instead of
specifying the table in JSON. It is explained below.

A request to convert this time series into a cube is specified as a JSON text file and may look like the following:

```json
{
  "productionName": "OKOSAT MSI 32V cube",
  "processor": "cubegen-2.0/xcube-levels",
  "processorParameters": {
    "parameters": {
      "timeAxisLength": 3,
      "chunkSizeX": 2048,
      "chunkSizeY": 2048,
      "namesNotToBeWritten": "num_obs,num_passes,centered_mjd,centered_max,lat,lon,y,x"
    }
  },
  "inputTableJson": {
    "entry": [
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/01/20250201-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 0,
        "writeChunksOnly": "false"
      },
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/02/20250202-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 1,
        "writeChunksOnly": "true"
      },
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/03/20250203-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 2,
        "writeChunksOnly": "true"
      }
    ]
  },
  "inputFormat": "NetCDF4-BEAM",
  "outputDir": "s3a://water-services/Norway",
  "outputReplacement": "test-okosat-s2-l3-32V-Norway-v2",
  "attempts": "1",
  "queue": "cyano"
}
```

The request specifies

- A name provided by the user. It will be displayed in queues.
- The processor, which is the combination of a processor package name and version and the processor (descriptor) name
- Processor parameters that override default values
- The inputs as a JSON-formatted table with columns input, timeIndex, and writeChunksOnly, in this case three product
  items. One of them has writeChunksOnly false to write the metadata of the cube only once.
- An input format that determins the time from globa attributes product metadata
- The target directory as S3 location and basename of the <basename>.levels directory
- attempts and queue as examples of other parameters that can be overridden

The result will be available in s3://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2.levels/ with sub-directories
0.zarr, ..., 5.zarr .
  
#### Request for a plain cube

There is another processor to generate a cube without levels. Either the request above or the following one shall be
used. The request is the same except for the processor:

```json
{
  "productionName": "OKOSAT MSI 32V cube",
  "processor": "cubegen-2.0/xcube-zarr",
  "processorParameters": {
    "parameters": {
      "timeAxisLength": 3,
      "chunkSizeX": 2048,
      "chunkSizeY": 2048,
      "namesNotToBeWritten": "num_obs,num_passes,centered_mjd,centered_max,lat,lon,y,x"
    }
  },
  "inputTableJson": {
    "entry": [
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/01/20250201-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 0,
        "writeChunksOnly": "false"
      },
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/02/20250202-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 1,
        "writeChunksOnly": "true"
      },
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/03/20250203-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 2,
        "writeChunksOnly": "true"
      }
    ]
  },
  "inputFormat": "NetCDF4-BEAM",
  "outputDir": "s3a://water-services/Norway",
  "outputReplacement": "test-okosat-s2-l3-32V-Norway-v2",
  "attempts": "1",
  "queue": "cyano"
}
```

The result will be available in s3://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2.zarr/ .

#### Generated cube on S3 

One level of the leveled cube now looks like the following:

```text
>>> ds = xr.open_dataset("s3://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2.levels/0.zarr", engine="zarr")
>>> ds
<xarray.Dataset> Size: 10GB
Dimensions:         (time: 3, y: 11640, x: 7780, one: 1)
Coordinates:
  * time            (time) datetime64[ns] 24B 2025-02-01 2025-02-02 2025-02-03
  * y               (y) float64 93kB 7.102e+06 7.102e+06 ... 6.404e+06 6.404e+06
  * x               (x) float64 62kB 2.418e+05 2.419e+05 ... 7.085e+05 7.086e+05
Dimensions without coordinates: one
Data variables:
    CHL             (time, y, x) float32 1GB ...
    CHL_algo        (time, y, x) float32 1GB ...
    SDD             (time, y, x) float32 1GB ...
    Turbidity       (time, y, x) float32 1GB ...
    Turbidity_algo  (time, y, x) float32 1GB ...
    adg             (time, y, x) float32 1GB ...
    blue            (time, y, x) float32 1GB ...
    crs             (one) float32 4B ...
    green           (time, y, x) float32 1GB ...
    red             (time, y, x) float32 1GB ...
Attributes:
    Conventions:  CF-1.4
    TileSize:     2048:2048
```
  
### Input tables

#### Input table as separate files

Instead of specifying the inputs in a parameter inputTableJson the inputs can be provided in a separate file. This file
is referenced in parameter inputTable in the request. The table file looks like the followng:

```text
input   timeIndex   writeChunksOnly
/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/01/20250201-P1D-L3-32V-60m-v0.7.nc 0   false
/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/02/20250202-P1D-L3-32V-60m-v0.7.nc 1   true
/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/03/20250203-P1D-L3-32V-60m-v0.7.nc 2   true
```

- The headline names the columns which become parameters. input is considered as input product.
- The separator between colums is the TAB character.
- There is one line with writeChunksOnly false to write the metadata of the cube.
     
#### Table formatting tool

This file can be generated with the cubetable.py tool available with Calvalus:

```text
Usage: cubetable.py [OPTIONS] optional input list file, and optional output
                    file, else stdin and stdout are used

  Conversion of a list of files into a table with timeIndex and
  writeChunksOnly columns, for cube generation requests.

Options:
  --timeIndex INTEGER  first timeIndex value, default 0
  --writeChunksOnly    whether to write no metadata at all, default false
  --sortByStartTime    whether to open each input and use startTime global
                       attribute for sorting, default false
  --help               Show this message and exit.
```

The tool can be used with shell pipelines or with an input file with a plain list of paths. It generates the header and
the additional columns. Example:

```shell
ls /calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/*/*nc | cubetable.py > special-requests/okosat-msi-32v-2025-02.table
```

#### Request submission with separate file

When the separate table is used then it depends on the tool used to submit the request how to refer to the table:

- calvalus request submit *request* *table*
- cht *request* --inputTable *table*
- cht *request*   # if the request contains the parameter inputTable

*request* is the path of a request, e.g. ```special-requests/okosat-msi-32v-2025-02.json``` . *table* in the *calvalus*
call is the path of the table file, e.g. ```special-requests/okosat-msi-32v-2025-02.table``` . *table* in the two *cht*
calls must be a file URL because the default file system would be the remote one. Example:
```file:///home/cvop/diascyano-inst/special-requests/okosat-msi-32v-2025-02.table``` . File URLs are always absolute
paths. As summary, the example calls:

```shell
calvalus request submit special-requests/okosat-msi-32v-2025-02.json special-requests/okosat-msi-32v-2025-02.table
cht special-requests/okosat-msi-32v-2025-02.json --inputTable file:///home/cvop/diascyano-inst/special-requests/okosat-msi-32v-2025-02.table
cht special-requests/okosat-msi-32v-2025-02-with-inputTable.json
```

and the request with inputTable:

```json
{
  "productionName": "OKOSAT MSI 32V cube",
  "processor": "cubegen-2.0/xcube-zarr",
  "processorParameters": {
    "parameters": {
      "timeAxisLength": 3,
      "chunkSizeX": 2048,
      "chunkSizeY": 2048,
      "namesNotToBeWritten": "num_obs,num_passes,centered_mjd,centered_max,lat,lon,y,x"
    }
  },
  "inputTable": "file:///home/cvop/diascyano-inst/special-requests/okosat-msi-32v-2025-02.table",
  "inputFormat": "NetCDF4-BEAM",
  "outputDir": "s3a://water-services/Norway",
  "outputReplacement": "test-okosat-s2-l3-32V-Norway-v2",
  "attempts": "1",
  "queue": "cyano"
}
```

### Cube consolidation

#### Time variable consolidation of a leveled or plain cube

After generation of the cube all values of the time variable are in separate files, each file containing a single value
only. Reading the cube requires access to all the time files. To speed this up the cube shall be consolidated. This
re-writes all time values into a single chunk for the complete time series.

```json
{
  "productionName": "OKOSAT MSI 32V cube consolidation",
  "processor": "cubegen-2.0/xcube-consolidate",
  "processorCall": "consolidate-cube.py s3a://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2.levels",
  "outputDir": "s3a://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2.levels",
  "outputPattern": "-d test-okosat-s2-l3-32V-Norway-v2.levels",
  "queue": "cyano"
}
```

- The processor xcube-consolidate rewrites the time variable of a cube.
- Both leveled cubes and plain cubes are handled by xcube-consolidate. The suffix of the cube name distinguishes the two
  cases.
- The target cube (in the moment) is named in processorCall, outputDir, and outputPattern.

### Time-chunked cubes

In addition to either a plain or a leveled cube a time-chunked cube can be generated. A time-chunked cube optimises time
series access. The time-chunked cube is generated from the same Level-3 inputs as the leveled cube or plain cube. 
    
#### Request for time-chunked cube generation

The request looks like the following.

```json
{
  "productionName": "OKOSAT S2 32V t-opt cube",
  "processor": "cubegen-2.0/xcube-t-opt",
  "inputTableJson": {
    "entry": [
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/01/20250201-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 0,
        "writeChunksOnly": "false"
      },
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/02/20250202-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 1,
        "writeChunksOnly": "true"
      },
      {
        "input": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/03/20250203-P1D-L3-32V-60m-v0.7.nc",
        "timeIndex": 2,
        "writeChunksOnly": "true"
      }
    ]
  },
  "inputFormat": "NetCDF4-BEAM",
  "aggregationParameters": {
    "parameters": {
      "aggregators": {
        "aggregator": [
          {
            "varNames": "CHL,CHL_algo,Turbidity,Turbidity_algo,SDD,adg",
            "timeShape": 3,
            "yShape": 11640,
            "xShape": 7780,
            "timeChunks": 30,
            "yChunks": 256,
            "xChunks": 256,
            "cubeMetadata": "{\"project\":\"okosat\",\"creator\":\"Brockmann Consult GmbH\"}"
          }
        ]
      }
    }
  },
  "outputDir": "s3a://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2-t_opt.zarr",
  "queue": "cyano",
  "attempts": "1",
  "maxReducers": "8"
}
```

- The processor is cubegen-2.0/xcube-t-opt.
- The input table and the input format is the same as with the previous requests to create the main cube.
- The variables to be included in the cube are listed. The RGB channels are usually dropped for the time-chunked cube.
- The extent of the cube as well as the chunking is defined.
- Optionally, cube metadata can be set as JSON string.
- The output directory by convention is close to the main cube.
- Other parameters like queue or attempts can be overridden.
- Reducing maxReducers from the default 16 to 8 is reasonable for this test as there is a single time chunk only. The
  number of reducers needs to be large enought not to overload a single reducer to collect its part of the output.
         
#### Time-chunked cube on S3

The t-opt cube now looks like the following:

```text
>>> ds = xr.open_dataset("s3://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2-t_opt.zarr", engine="zarr", chunks={"time": 30})
>>> ds
<xarray.Dataset> Size: 591GB
Dimensions:         (time: 3, y: 11640, x: 7780)
Coordinates:
  * time            (time) datetime64[ns] 2kB 2025-02-01 2025-02-02 ... NaT NaT
  * y               (y) float64 93kB 7.102e+06 7.102e+06 ... 6.404e+06 6.404e+06
  * x               (x) float64 62kB 2.418e+05 2.419e+05 ... 7.085e+05 7.086e+05
Data variables:
    CHL             (time, y, x) float32 99GB dask.array<chunksize=(30, 256, 256), meta=np.ndarray>
    CHL_algo        (time, y, x) float32 99GB dask.array<chunksize=(30, 256, 256), meta=np.ndarray>
    Turbidity       (time, y, x) float32 99GB dask.array<chunksize=(30, 256, 256), meta=np.ndarray>
    Turbidity_algo  (time, y, x) float32 99GB dask.array<chunksize=(30, 256, 256), meta=np.ndarray>
    SDD             (time, y, x) float32 99GB dask.array<chunksize=(30, 256, 256), meta=np.ndarray>
    adg             (time, y, x) float32 99GB dask.array<chunksize=(30, 256, 256), meta=np.ndarray>
    spatial_ref     float32 4B ...
Attributes:
    project:  okosat
    creator:  Brockmann Consult GmbH
```

A time-chunked cube does not need consolidation. The time variable has reasonable chunks like the other variables.

### Credentials

The HDFS-based Calvalus cluster at BC uses hdfs://calvalus as its primary file system. It can be read and written
according to the Linux file system credentials that distinguishes users, groups, and optionally ACLs. Calvalus clusters
in the cloud use a primary file system hosted on a bucket on S3. The bucket and the credentials for it are commonly
stored in the calvalus configuration used by the processing system instance. If a bucket different from the primary file
system of the Calvalus system is the target for the created data cube then the credentials for that bucket must be
provided either by the request or by the calvalus configuration for the Calvalus cluster.

For the cht client, the default location of this configuration is ~/.calvalus/calvalus.config . It can be overridden by
an environment variable CALVALUS_CONFIG in the my script of the processing system instance. For the calvalus REST client
the location of the calvalus configuration is in the content/ directory of the gateway server.

The configuration for a target bucket s3://water-services on AWS is

```text
fs.s3a.bucket.water-services.endpoint = s3.amazonaws.com
fs.s3a.bucket.water-services.endpoint.region = eu-central-1
fs.s3a.bucket.water-services.access.key = ...
fs.s3a.bucket.water-services.secret.key = ...
fs.s3a.bucket.water-services.connection.ssl.enabled = false
```

This either needs to be provided with the request, or it is part of the calvalus configuration in addition to the
credentials for the primary file system bucket which for example may be s3://cyano .

### Understanding cube generation

#### Processor descriptors

There are three processor descriptors that corresond to the three example requests of the previous section. They use
processors and writers of zarr for SNAP.

The descriptor for cubegen-2.0/xcube-levels looks like the following:

```json
{
  "processorType": "snap-operator",
  "productionType": "processing",
  "processorName": "XCube",
  "processorParameters": {
    "parameters": {
      "chunkSizeX": 2048,
      "chunkSizeY": 2048,
      "namesNotToBeWritten": "num_obs,num_passes,centered_mjd,centered_max,lat,lon,y,x",
      "resampleOnPyramidLevels": true,
      "encoding": "littleendian",
      "jsonFormattedCubeMetadataStr": "{}"
    }
  },
  "checkIntersection": "false",
  "inputSubsetting": "false",
  "outputSubsetting": "true",
  "outputFormat": "xcube-levels",
  "outputPattern": ".*",
  "queue": "default",
  "failurePercent": "0",
  "attempts": "3",
  "timeout": "3600",
  "forceReprocess": "true",
  "processingMemory": "7680",
  "snap.tileCache": "3072",
  "mapreduce.map.cpu.vcores": "4",
  "processorBundles": "cubegen-2.0",
  "calvalus": "calvalus-2.29",
  "snap": "snap-9.7cv",
  "processorDescriptor": {
    "title": "xcube levels generation",
    "version": "1.0",
    "description": "Initial concurrent generation of an xcube with a pyramid",
    "authorisation": [
      "group:bc"
    ],
    "inputProductTypes": [
      "L3"
    ],
    "outputProductType": "xcube-levels",
    "outputFormats": [
      "zarr"
    ],
    "parameterDescriptor": {
      "queue": {
        "title": "Processing queue, default 'hroc4'",
        "type": "string"
      },
      "attempts": {
        "title": "Number of retries, default '4'",
        "type": "string"
      }
    }
  }
}
```

The descriptor complements the parameters provided in the request. It contains

- processor name XCube with default parameters
- parameter resampleOnPyramidLevels and output format xcube-levels to generate a levels cube
- memory settings and other default settings
- number of vcores per task, 4 for a cluster in the cloud that is configured with a factor of 4 vcores per available
  vcore
- processor package
- descriptor with authorisation for group bc
      
#### Processor implementation

The processor package cubegen-2.0 contains the following files for cube generation processors that use the SNAP writer
and jzarr:

```text
  /calvalus-production2:/cyanoalert/calvalus/software/1.0/cubegen-2.0:
  total used in directory 4540 available 4 GiB       
  -rwxrwxr-x 1 cvop    1744 Nov 21 12:20 xcube-levels-descriptor.json*
  -rwxrwxr-x 1 cvop    1744 Nov 21 12:20 xcube-zarr-descriptor.json*   
  -rwxrwxr-x 1 cvop    2182 Nov 21 11:58 xcube-t-opt-descriptor.json*
  -rwxrwxr-x 1 cvop  359548 Apr 13  2026 snap-cubes-1.1.6-SNAPSHOT.jar*
  -rwxrwxr-x 1 cvop   78349 Apr 13  2026 jzarr-0.3.7-SNAPSHOT.jar*
  -rwxrwxr-x 1 cvop 4061482 Apr 13  2026 cdm-core-5.3.3.jar*
  -rwxrwxr-x 1 cvop   41123 Apr 13  2026 commons-cli-1.2.jar*
  -rwxrwxr-x 1 cvop   11008 Apr 13  2026 jblosc-1.0.1.jar*
  -rwxrwxr-x 1 cvop   53352 Apr 13  2026 libblosc.so*
```

- The first three files are the descriptors explained here.
- The jar files and the shared library contain the implementation of the XCube SNAP operator and the writer for the
  xcube-levels and xcube-zarr format.
                                          
#### Processor descriptor for t-opt cubes

The descriptor for time-chunked cube generation does not use the XCube SNAP operator and writer. It uses map-reduce to
read the inputs, stream the data, and write time chunks. Several temporally subsequent input products contribute to a
temporal chunk, and each input product contributes to several spatial chunks. A CubeMapper, CubePartitioner, and
CubeReducer of Calvalus implement this production type. The descriptor looks like the following:

```json
{
  "productionType": "l3-agg",
  "mapreduce.job.map.class": "com.bc.calvalus.processing.mosaic2.CubeMapper",
  "mapreduce.job.partitioner.class": "com.bc.calvalus.processing.mosaic2.CubePartitioner",
  "mapreduce.job.reduce.class": "com.bc.calvalus.processing.mosaic2.CubeReducer",
  "mapreduce.map.output.key.class": "com.bc.calvalus.processing.mosaic2.CubeIndexWritable",
  "mapreduce.map.output.value.class": "com.bc.calvalus.processing.mosaic2.CubeChunkWritable",
  "checkIntersection": "false",
  "aggregationParameters": {
    "parameters": {
      "aggregators": {
        "aggregator": [
          {
            "type": "TimeChunkedCube",
            "yChunks": 256,
            "xChunks": 256,
            "byteOrder": "littleendian",
            "compression": "zlib,level:1"
          }
        ]
      }
    }
  },
  "mapreduce.job.outputformat.class": "org.apache.hadoop.mapreduce.lib.output.LazyOutputFormat",
  "mapreduce.output.lazyoutputformat.outputformat": "com.bc.calvalus.processing.beam.S3aCompatibleOutputFormat",
  "queue": "default",
  "failurePercent": "0",
  "attempts": "3",
  "timeout": "3600",
  "forceReprocess": "true",
  "processingMemory": "4096",
  "aggregationMemory": "4096",
  "maxReducers": "16",
  "mapreduce.map.cpu.vcores": "4",
  "mapreduce.reduce.cpu.vcores": "4",
  "calvalus": "calvalus-2.29",
  "snap": "snap-9.7cv",
  "processorDescriptor": {
    "title": "xcube t-opt generation",
    "version": "1.0",
    "description": "Initial concurrent generation of a time-chunked xcube",
    "authorisation": [
      "group:bc"
    ],
    "inputProductTypes": [
      "L3"
    ],
    "outputProductType": "xcube-t-opt",
    "outputFormats": [
      "zarr"
    ],
    "parameterDescriptor": {
      "queue": {
        "title": "Processing queue, default 'default'",
        "type": "string"
      },
      "attempts": {
        "title": "Number of retries, default '3'",
        "type": "string"
      }
    }
  }
}
```

- The production type is based on l3-agg but defines its specific mapper and reducer implementations.
- The defaults for aggregation parameters provide spatial chunks of 256 x 256 pixels.
- memory settings and other default settings
- number of vcores per task, 4 for a cluster in the cloud that is configured with a factor of 4 vcores per available
  vcore
- no processor package, but calvalus and snap
- descriptor with authorisation for group bc

The mapper and reducer implementations are part of Calvalus. They are not part of the processor package.

### Cube extension

#### Extension of non-consolidated cubes

If the cube is generated as described above and the time variable has NOT been consolidated then the approach for
creating the cube can also be used to extend the cube by a time step. Usually, instead of a table of inputs the single
input to be appended is directly listed in the request, together with its frame number (timeIndex) as parameter.

```json
{
  "productionName": "OKOSAT MSI 32V cube extension 2025-02-04",
  "processor": "cubegen-2.0/xcube-levels",
  "processorParameters": {
    "parameters": {
      "timeIndex": 3,
      "writeChunksOnly": "false",
      "timeAxisLength": 4,
      "chunkSizeX": 2048,
      "chunkSizeY": 2048,
      "namesNotToBeWritten": "num_obs,num_passes,centered_mjd,centered_max,lat,lon,y,x"
    }
  },
  "inputpath": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/04/20250204-P1D-L3-32V-60m-v0.7.nc",
  "inputFormat": "NetCDF4-BEAM",
  "outputDir": "s3a://water-services/Norway",
  "outputReplacement": "test-okosat-s2-l3-32V-Norway-v2",
  "forceReprocess": "true",
  "queue": "default"
}
```

The descriptor is the same as for generating the cube. This request writes the fourth time slice into the data and
re-writes the metadata. The parameter forceReprocess makes the append happen though the output cube already exists.
Else, the request would be skipped.

The cube now looks like the following:

```text
>>> ds = xr.open_dataset("s3://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2.levels/0.zarr", engine="zarr")
>>> ds
<xarray.Dataset> Size: 13GB
Dimensions:         (time: 4, y: 11640, x: 7780, one: 1)
Coordinates:
  * time            (time) datetime64[ns] 32B 2025-02-01 ... 2025-02-04
  * y               (y) float64 93kB 7.102e+06 7.102e+06 ... 6.404e+06 6.404e+06
  * x               (x) float64 62kB 2.418e+05 2.419e+05 ... 7.085e+05 7.086e+05
Dimensions without coordinates: one
Data variables:
    CHL             (time, y, x) float32 1GB ...
    CHL_algo        (time, y, x) float32 1GB ...
    SDD             (time, y, x) float32 1GB ...
    Turbidity       (time, y, x) float32 1GB ...
    Turbidity_algo  (time, y, x) float32 1GB ...
    adg             (time, y, x) float32 1GB ...
    blue            (time, y, x) float32 1GB ...
    crs             (one) float32 4B ...
    green           (time, y, x) float32 1GB ...
    red             (time, y, x) float32 1GB ...
Attributes:
    Conventions:  CF-1.4
    TileSize:     2048:2048
```

The same approach can be used with plain cubes. The processor is cubegen-2.0/xcube-zarr instead of
cubegen-2.0/xcube-levels .

#### Cube extension for consolidated cubes

If the cube is consolidated then appending to the cube cannot use the SNAP writer. The following request appends a time
step to the cube:

```json
{
  "productionName": "OKOSAT MSI cube 2025-06-04",
  "processor": "cubegen-2.0/xcube-extend",
  "processorCall": "extend-levels-cube.py --chunksize_x 2048 --chunksize_y 2048 --names_not_to_be_written num_obs,num_passes,centered_mjd,centered_max,lat,lon --framenumber 3 s3a://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2.levels *.nc",
  "inputPath": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/04/20250204-P1D-L3-32V-60m-v0.7.nc",
  "outputDir": "s3a://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2.levels",
  "outputPattern": "-d test-okosat-s2-l3-32V-Norway-v2.levels",
  "queue": "default"
}
```

- The processor xcube-extend appends to a leveled or a plain cube. The distinction is made by the suffix of the cube
  name, .levels or .zarr .
- The target cube (in the moment) is named in processorCall, outputDir, and outputPattern.
- The processorCall parameter contains the framenumber (timeIndex) to be added.
- Chunk sizes and names not to be written in procesorCall must match the paramter values of the initial cube generation.

#### Cube extension for time-chunked cubes

If there is a t-opt cube in addition to the leveled or plain one then the t-opt cube shall be extended as well. A
request looks like the following:

```json
{
  "productionName": "OKOSAT MSI t-opt cube 2025-06-04",
  "processor": "cubegen-2.0/xcube-extend-t-opt",
  "processorCall": "extend-t-opt-cube.py --chunksize_x 128 --chunksize_y 128 --names_not_to_be_written num_obs,num_passes,centered_mjd,centered_max,lat,lon,red,green,blue --framenumber 3 s3a://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2-t_opt.zarr *.nc",
  "inputPath": "/calvalus/projects/okosat/l3-msi-0.7/32V/2025/02/04/20250204-P1D-L3-32V-60m-v0.7.nc",
  "outputDir": "s3a://water-services/Norway/test-okosat-s2-l3-32V-Norway-v2-t_opt.zarr",
  "queue": "default"
}
```

- The processor xcube-extend-t-opt appends to a time-chunked cube.
- The cube is named twice, in the processorCall parameter and in outputDir.
- Chunk sizes and names not to be written must correspond to the values during initial t-opt cube generation

### Understanding cube extension

Extending a leveled cube is implemented in Python using xarray. 

#### Processor descriptors

The descriptor complements what has been specified in the request.

```json
{
  "productionType": "processing",
  "processorType": "python-operator",
  "processorName": "extend-cube",
  "condaEnv": "conda-calvalus",
  "outputCompression": "dir2",
  "mapreduce.job.outputformat.class": "com.bc.calvalus.processing.beam.S3aCompatibleOutputFormat",
  "queue": "default",
  "failurePercent": "0",
  "attempts": "3",
  "timeout": "1800",
  "executableMemory": "4096",
  "mapreduce.map.cpu.vcores": "4",
  "processorBundles": "cubegen-2.0,conda-calvalus-1.5",
  "calvalus": "calvalus-2.29",
  "snap": "snap-9.7cv",
  "processorDescriptor": {
    "title": "xcube append",
    "version": "1.0",
    "description": "Appending to a consolidated xcube with or without a pyramid",
    "authorisation": [
      "group:bc"
    ],
    "inputProductTypes": [
      "L3"
    ],
    "outputProductType": "xcube",
    "outputFormats": [
      "zarr"
    ],
    "parameterDescriptor": {
      "queue": {
        "title": "Processing queue, default 'default'",
        "type": "string"
      },
      "attempts": {
        "title": "Number of retries, default '4'",
        "type": "string"
      }
    }
  }
}
```

The descriptor ```cube-extend-descriptor.json``` specifies

- production type and processor name
- processor package cubegen-2.0 and a conda package conda-calvalus.
- outputCompression dir2 to archive the zarr directory tree
- memory settings and defaults
- authorisation for group bc

Extending a t-opt cube is implemented as a Python processor as well. The descriptor for that is the following:

```json
{
  "productionType": "processing",
  "processorType": "python-operator",
  "processorName": "extend-t-opt-cube",
  "condaEnv": "conda-calvalus",
  "outputPattern": "-d *.zarr",
  "outputCompression": "dir2",
  "mapreduce.job.outputformat.class": "com.bc.calvalus.processing.beam.S3aCompatibleOutputFormat",
  "queue": "default",
  "failurePercent": "0",
  "attempts": "3",
  "timeout": "1800",
  "executableMemory": "4096",
  "mapreduce.map.cpu.vcores": "4",
  "processorBundles": "cubegen-2.0,conda-calvalus-1.5",
  "calvalus": "calvalus-2.29",
  "snap": "snap-9.7cv",
  "processorDescriptor": {
    "title": "xcube t-opt append",
    "version": "1.0",
    "description": "Appending to a t-opt xcube",
    "authorisation": [
      "group:bc"
    ],
    "inputProductTypes": [
      "L3"
    ],
    "outputProductType": "xcube-levels",
    "outputFormats": [
      "zarr"
    ],
    "parameterDescriptor": {
      "queue": {
        "title": "Processing queue, default 'default'",
        "type": "string"
      },
      "attempts": {
        "title": "Number of retries, default '4'",
        "type": "string"
      }
    }
  }
}
```

It specifies

- production type and processor name extend-t-opt-cube
- processor package cubegen-2.0 and a conda package conda-calvalus.
- outputCompression dir2 and an outputPattern to recognise the result, to archive the zarr directory tree
- memmory settings and defaults
- authorisation for group bc

These two processors use a shell script extend-cube.py and extend-t-opt-cube.py respectively

- to retrieve a cube skeleton
- to retrieve the last chunk to be appended to in case of extend-t-opt-cube
- to check that the appended frame fits to the cube length
- to preserve or re-create consistency of the cube by a backup of the skeleton
- to call a python script that extends the cube locally
- to push the updates back to the remote cube
- to let Calvalus archive the .zmetadata to finish the transaction of the update
         
#### Processor implementation

The processor package cubegen-2.0 contains the following files for these processors:

```text
  /calvalus-production2:/cyanoalert/calvalus/software/1.0/cubegen-2.0:
  total used in directory 4540 available 4 GiB    
  -rwxrwxr-x 1 cvop    1475 Dec  3 15:42 xcube-consolidate-descriptor.json*
  -rwxrwxr-x 1 cvop    1307 Dec  3 16:40 xcube-extend-descriptor.json*
  -rwxrwxr-x 1 cvop    1332 Nov 27 22:27 xcube-extend-t-opt-descriptor.json*   
  -rwxrwxr-x 1 cvop    6376 Dec  3 16:09 consolidate-cube.py*
  -rwxrwxr-x 1 cvop     664 Nov 28 20:36 consolidate-time-variable.py*   
  -rwxrwxr-x 1 cvop       6 Nov 22 18:30 optimise-cube-dummy-input.txt*
  -rwxrwxr-x 1 cvop     797 Nov 26 09:49 cube-credentials.vm*
  -rwxrwxr-x 1 cvop    4321 Dec  3 16:09 extend-cube.py*
  -rwxrwxr-x 1 cvop    5325 Dec  3 16:29 extend-time-step.py*
  -rwxrwxr-x 1 cvop    4431 Nov 28 22:12 extend-t-opt-cube.py*
  -rwxrwxr-x 1 cvop    3902 Sep 18 18:47 extend-t-opt-time-step.py*
```

- The first three files are the descriptors explained here.
- consolidate is implemented by a wrapper script and a python processor that uses xarry to read and write the cube
  locally. The wrapper script is actually a shell script despite of its prefix.
- The dummy input is used in the consolidate descriptor to avoid the cube as input. Only its skeleton shall be read.
- The cube credentials template will be filled with S3 credentials at runtime. It is used by all three processors.
- Cube extension is implemented by a wrapper script and a Python processor as well.
- The same holds for extending t-opt cubes.

## Application part
          
This section describes how to migrate gen1-based cubes and cube extension workflows.

### Cubes Overview

The following table lists the current water service cubes with daily extension.

| service                | instance   | input       | transformation  | cubes                                    | method           |
|------------------------|------------|-------------|-----------------|------------------------------------------|------------------|
| olcinrt                | cyanoalert | OLCI L1     | L2 processing   |                                          |                  |
| olci-water-services-v1 | cyanoalert | OLCI L2     | GEO, rename     | GEO zarr,t-opt (gdansk demo cube)        | gen1 on xcube VM |
| olcicube-app-v2        | cyanoalert | OLCI L2     | GEO, mask, pack | GEO zarr                                 | gen1 on xcube VM |
| okosat-olci-nrt        | cyanoalert | OLCI L3 ARD | none            | UTM levels,t-opt                         | xarray           |
| hamburgl2nrt           | cyanoalert | MSI 20m UTM | GEO, mask, ndwi | GEO zarr,t-opt                           | gen1 on Calvalus |
| llur                   | cyanoalert | MSI 60m UTM | GEO, rename     | GEO zarr                                 | gen1 on Calvalus |
| ostramellansverige     | cyanoalert | MSI 60m UTM | GEO, rename     | GEO zarr                                 | gen1 on Calvalus |
| elbeestuarynrt         | cyanoalert | MSI 60m UTM | GEO, rename     | GEO zarr non-consolidated                | jzarr            |
| ws-s2-oderso-v3        | diasoder   | MSI 20m ARD | none            | UTM levels, non-consolidated, t-opt 2025 | jzarr            |
| ferro-msi-nrt          | diascyano  | MSI 60m UTM | mask            | UTM zarr non-consolidated                | jzarr            |
| cyanobloom-msi-nrt     | diascyano  | MSI 20m UTM | mask            | UTM zarr non-consolidated                | jzarr            |
| okosat-msi-nrt         | diascyano  | MSI 60m ARD | none            | UTM levels,t-opt                         | xarray           |
         
*transformation* lists the updates applied to the input to generate a cube slice. *GEO* is re-projection, *mask* is the application of a valid pixel expression to variables, *rename* is a change of the variable names different in input and cube, *pack* is a particular encoding in short values, and *ndwi* is the band-maths computation of additional cube variables. None of these are suported by the cube extend approach. The cube extension approach requires that the input is ARD already.

*method* distinguishes gen1 on xcube VM, gen1 on Calvalus, jzarr, and xarray.

- gen1 on xcube VM is implemented by remote ssh execution of a script on the xcube VM to extend a local copy of a cube using a YAML configuration available on the xcube VM. The changed cube is sync'ed to the target S3 file system.
- gen1 on Calvalus is implemented by retrieving a cube skeleton, extension of it with xcube gen1, and archiving of the updates.
- jzarr is implemented by a SNAP operator and a jzarr writer. It needs the timeIndex of the slice to be added, does not read but only write to the cube using the HDFS S3A file system driver. It rewrites metadata. It cannot be applied to consolidated cubes.
- xarray is implemented by retrieving a cube skeleton, extension of it with xarray, and archiving of the updates. Retrieval and archiving is mainly done with s5cmd.

The cubes are:

```shell
s3://bc-demo-cubes/Sweden/ws-s3-l2-gdansk-Sweden-v1.zarr
s3://bc-demo-cubes/Sweden/ws-s3-l2-gdansk-Sweden-v1-t_opt.zarr
s3://water-services/Sweden/app-l2c-cyanoalert-olci-balt-Sweden-v2.zarr
s3://water-services/Norway/okosat-s3-l3-olci-0.7-Norge-v1.levels
s3://water-services/Hamburg/ws-s2-l2-Hamburg-20m-v5.zarr
s3://water-services/Hamburg/ws-s2-l2-Hamburg-20m-v5-t_opt.zarr
s3://water-services/Germany/ws-s2-l3-llur-60m-v4.zarr
s3://water-services/Sweden/ws-s2-l3-ostramellansverige-Sweden-60m-v1.zarr
s3://water-services/Sweden/ws-s2-l3-ostramellansverige-Sweden-60m-v1-125x128x128-t_opt_2.zarr TBC
s3://water-services/Hamburg/ws-s2-l3-ElbeEstuary-60m-v1.zarr
s3://water-services/Hamburg/ws-s2-l3-ElbeEstuary-60m-v1-t_opt.zarr
s3://oderso-cubes/oder/ws-s2-l3-oderso-GER-20m-v4.levels
s3://ferro-cubes/S2/ferro-barleber-wq-v1.1.zarr
s3://ferro-cubes/S2/ferro-droda-wq-v1.1.zarr
s3://ferro-cubes/S2/ferro-enapusulanrusutpitkakarhujarvi-wq-v1.1.zarr
s3://ferro-cubes/S2/ferro-fure-wq-v1.1.zarr
s3://ferro-cubes/S2/ferro-lipno-wq-v1.1.zarr
s3://ferro-cubes/S2/ferro-muggelsee-wq-v1.1.zarr
s3://ferro-cubes/S2/ferro-rimov-wq-v1.1.zarr
s3://ferro-cubes/S2/ferro-vahaselka-wq-v1.1.zarr
s3://ferro-cubes/S2/ferro-vrchlice-wq-v1.1.zarr
s3://cyanobloom-cubes/Bellus/cyanobloom-s2-l2-Bellus-20m-v3.zarr
s3://cyanobloom-cubes/Urrunaga/cyanobloom-s2-l2-Urrunaga-20m-v3.zarr
s3://cyanobloom-cubes/Vaxjo/cyanobloom-s2-l2-Vaxjo-20m-v3.zarr
s3://cyanobloom-cubes/Westeinderplassen/cyanobloom-s2-l2-Westeinderplassen-20m-v3.zarr
s3://water-services/Norway/okosat-s2-l3-32V-Norway-v3.levels
s3://water-services/Norway/okosat-s2-l3-32V-Norway-v3-t_opt.zarr
s3://water-services/Norway/okosat-s2-l3-32W-Norway-v3.levels
s3://water-services/Norway/okosat-s2-l3-32W-Norway-v3-t_opt.zarr
s3://water-services/Norway/okosat-s2-l3-33W-Norway-v3.levels
s3://water-services/Norway/okosat-s2-l3-33W-Norway-v3-t_opt.zarr
s3://water-services/Norway/okosat-s2-l3-34W-Norway-v3.levels
s3://water-services/Norway/okosat-s2-l3-34W-Norway-v3-t_opt.zarr
s3://water-services/Norway/okosat-s2-l3-35W-Norway-v3.levels
s3://water-services/Norway/okosat-s2-l3-35W-Norway-v3-t_opt.zarr
```

### Target configuration

It is a goal to harmonise the solutions for the different cubes and to get rid of gen1 that is not maintained. During this harmonisation, cubes themselves may be modified as well, e.g. regarding projection, level cubes, consolidation, or the availability of a t-opt cube, or they shall remain as they are. Since consolidation is important for performance of long cubes the jzarr approach shall be replaced for cube extension by the xarray approach. The workflow scripts for the different cubes are from different software states as well.

The target can be

- to ensure the input is L3 ARD in the target projection with the target variables, masks applied
- to either have a plain zarr cube or a levels cube, consolidated, and optionally a t-opt cube
- use harmonised names for cubes, variables, versions, metadata; remove older versions from storage
- to use the xarray method for cube extension
- to trigger production by ingestion or by catalogue queries, to filter by granules or list of relorbit offset times
- to ensure sequential cube extension and gap handling
             
If cubes are re-generated then MSI cubes should be in UTM projection instead of the geographic one used for the older cubes. OLCI cubes may also use a target grid that is close to the source pixel size. If the grid is geographic then equi-rectangular pixels are an option. 

### OLCI Gdansk cube

#### Test request for ARD generation

The Level 2 products for the historical data are already processed. To bring them into the form the cube requires they shall be reprojected and restricted to the desired variables. The request uses a processor ws-olci-ard-gdansk and a polygon as spatial input filter.

```json
{
    "productionName" : "Water ARD Gdansk 2026-07",
    "processor"      : "cubegen-2.0/ws-olci-ard-gdansk",
    "inputPath"      : "/calvalus/projects/cyanoalert/olci-l2-nrt/Sweden/2026/07/L2_of_.*.nc",
    "regionGeometry" : "POLYGON((17.333333 53.333333,17.333333 56.0,22.666666 56.0,22.666666 53.333333,17.333333 53.333333))",
    "outputDir"      : "/calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07"
}
```
                      
The respective descriptor refers to a SNAP graph ws-olci-ard-gdansk(-graph.xml) in processor package water-services-2.0:

```json
{
    "processorName"    : "ws-olci-ard-gdansk",
    "processorType"    : "snap-graph",
    "productionType"   : "processing",

    "inputSubsetting"  : "false",
    "outputSubsetting" : "false",
    "outputFormat"     : "NetCDF4",
    
    "queue"            : "cyano",
    "timeout"          : "600",
    "attempts"         : "3",
    "failurePercent"   : "0",
    "processingMemory" : "4096",
    "snap.tileCache"   : "2048",

    "processorBundles" : "water-services-2.0",
    "calvalus"         : "calvalus-2.29",
    "snap"             : "snap-9.7cv",

    "processorDescriptor": {
        "title": "Water services ARD generation for Baltic Sea Gdansk from L2",
        "version": "1.0",
        "description": "Selects output variables, applies flags, and reprojects L2 for Baltic Sea near Gdansk",
        "authorisation": [ "group:bc" ],
        "inputProductTypes": [ "OLCI_L2" ],
        "outputProductType": "OLCI_ARD",
        "outputFormats": [ "NetCDF4" ],
        "outputBandDescriptor": {
            "rhow_4": { "title": "Atmospherically corrected angular dependent water leaving reflectances at 490.0 nm",
                        "type": "float" },
            "rhow_6": { "title": "Atmospherically corrected angular dependent water leaving reflectances at 560.0 nm",
                        "type": "float" },
            "rhow_8": { "title": "Atmospherically corrected angular dependent water leaving reflectances at 665.0 nm",
                        "type": "float" },
            "Chlorophyll": { "title": "Chlorophyll concentration",
                          "type": "float" }
        }
    }
}
```

The SNAP graph computes chlorophyll, merges with the input again, reprojects to the target grid for the Gdansk area, and restricts to the desired bands.   

```xml
<graph id="olci_ard">
    <version>1.0</version>

    <header>
        <source name="l2">${inputPath}</source>
        <target refid="bandsubset" />
    </header>

    <node id="chlorophyll">
        <operator>BandMaths</operator>
        <sources>
            <sourceProducts>l2</sourceProducts>
        </sources>
        <parameters>
            <targetBands>
                <targetBand>
                    <name>Chlorophyll</name>
                    <type>float32</type>
                    <expression>(not nan(chl_merged_pitarch10_50) and not (c2rcc_flags.Cloud_risk and quality_flags.bright)) ? chl_merged_pitarch10_50 : NaN</expression>
                    <description>Chlorophyll-a concentration</description>
                    <unit>g m^-3</unit>
                    <noDataValue>NaN</noDataValue>
                </targetBand>
            </targetBands>
        </parameters>
    </node>
    <node id="merge">
      <operator>Merge</operator>
      <sources>
        <masterProduct>l2</masterProduct>
        <sourceProducts>chlorophyll</sourceProducts>
      </sources>
      <parameters>
        <includes>
          <include>
            <productId>masterProduct</productId>
            <namePattern>rtoa_(4|6|8)</namePattern>
          </include>
        </includes>
      </parameters>
    </node>
    <node id="reprojection">
        <operator>Reproject</operator>
        <sources>
            <source>merge</source>
        </sources>
        <parameters>
            <crs>EPSG:4326</crs>
            <referencePixelX>-0.5</referencePixelX>
            <referencePixelY>-0.5</referencePixelY>
            <easting>17.333333</easting>
            <northing>56</northing>
            <pixelSizeX>0.0052083333</pixelSizeX>
            <pixelSizeY>0.0027777778</pixelSizeY>
            <width>1024</width>
            <height>1024</height>
        </parameters>
    </node>
    <node id="bandsubset">
      <operator>Subset</operator>
      <sources>
        <source>reprojection</source>
      </sources>
      <parameters>
        <sourceBands>Chlorophyll,rtoa_4,rtoa_6,rtoa_8</sourceBands>
        <copyMetadata>true</copyMetadata>
      </parameters>
    </node>
</graph>
```

This can be applied to the complete series of Level 2. 
The Graph and processor could be generalised regarding the area and reprojection parameters to cover other areas as well.
 
#### Test request for cube generation

The cube generation request uses the processor described in the reference section. The generation of a plain cube is shown here. It can be a leveled cube instead, and a t-opt cube can be generated in addition.

```json
{
    "productionName" : "Water cube Gdansk 2026-07",
    "processor"      : "cubegen-2.0/xcube-zarr",
    "processorParameters" : {
        "parameters": {
            "timeAxisLength": 66,
            "chunkSizeX": 512,
            "chunkSizeY": 512
        }
    },
    "inputTable"       : "file:///home/cvop/cyanoalert-inst/special-requests/test-ws-olci-cube-gdansk.table",
    "inputFormat"      : "NetCDF4-BEAM",
    "outputDir"        : "s3a://bc-demo-cubes/Sweden/",
    "outputReplacement": "test-ws-s3-l2-gdansk-Sweden-v2",
    "snap"             : "snap-9.6cv"
}
```

- snap-9.6cv is used here instead of snap-9.7cv because the latter runs into a problem reading the NetCDF ARD inputs for a reason not yet understood.
   
#### Generating the input table

The table *test-ws-olci-cube-gdansk.table* can be generated with

```shell
ls /calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/*nc \
| sort -t _ -k 12 \
| cubetable.py \
> special-requests/test-ws-olci-cube-gdansk.table
```

The sort command sorts the files by acquisition date (from position after the 11th _). cubetable.py adds count and false or true like in

```shell
ls /calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/*nc \
| sort -t _ -k 12 \
| cubetable.py \
| head

input   timeIndex       writeChunksOnly
/calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/L2_of_L2_of_S3B_OL_1_EFR____20260701T090534_20260701T090834_20260701T110301_0179_121_378_1980_MAR_O_NR_004.SEN3.nc        0       false
/calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/L2_of_L2_of_S3A_OL_1_EFR____20260701T094415_20260701T094715_20260701T114143_0179_141_136_1980_MAR_O_NR_004.SEN3.nc        1       true
/calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/L2_of_L2_of_S3B_OL_1_EFR____20260702T083923_20260702T084223_20260702T103608_0179_122_007_1980_MAR_O_NR_004.SEN3.nc        2       true
/calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/L2_of_L2_of_S3A_OL_1_EFR____20260702T091804_20260702T092104_20260702T111537_0180_141_150_1980_MAR_O_NR_004.SEN3.nc        3       true
/calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/L2_of_L2_of_S3A_OL_1_EFR____20260703T085153_20260703T085453_20260703T104816_0179_141_164_1980_MAR_O_NR_004.SEN3.nc        4       true
/calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/L2_of_L2_of_S3B_OL_1_EFR____20260703T095411_20260703T095711_20260703T115154_0179_122_022_1980_MAR_O_NR_004.SEN3.nc        5       true
/calvalus/projects/cyanoalert/olci-ard/Gdansk/2026/07/L2_of_L2_of_S3A_OL_1_EFR____20260704T082542_20260704T082842_20260704T102210_0180_141_178_1980_MAR_O_NR_004.SEN3.nc        6       true
```
 
#### Test cube on S3

The generated cube looks like the following:

```txt
>>> ds = xr.open_dataset("s3://bc-demo-cubes/Sweden/test-ws-s3-l2-gdansk-Sweden-v2.zarr", engine="zarr", chunks=2048)
>>> ds
<xarray.Dataset> Size: 1GB
Dimensions:      (time: 66, lat: 1024, lon: 1024, bnds: 2)
Coordinates:
  * time         (time) datetime64[ns] 528B 2026-07-01T09:06:56.916032768 ......
  * lat          (lat) float64 8kB 56.0 55.99 55.99 55.99 ... 53.16 53.16 53.16
  * lon          (lon) float64 8kB 17.34 17.34 17.35 17.35 ... 22.66 22.66 22.67
    lat_bnds     (lat, bnds) float64 16kB dask.array<chunksize=(1024, 2), meta=np.ndarray>
    lon_bnds     (lon, bnds) float64 16kB dask.array<chunksize=(1024, 2), meta=np.ndarray>
Dimensions without coordinates: bnds
Data variables:
    Chlorophyll  (time, lat, lon) float32 277MB dask.array<chunksize=(66, 1024, 1024), meta=np.ndarray>
    rtoa_4       (time, lat, lon) float32 277MB dask.array<chunksize=(66, 1024, 1024), meta=np.ndarray>
    rtoa_6       (time, lat, lon) float32 277MB dask.array<chunksize=(66, 1024, 1024), meta=np.ndarray>
    rtoa_8       (time, lat, lon) float32 277MB dask.array<chunksize=(66, 1024, 1024), meta=np.ndarray>
Attributes:
    Conventions:  CF-1.4
    TileSize:     512:512
```
  
### Okosat OLCI cube generation workflow

The Okosat OLCI workflow is triggered by ingestion of OLCI L1B NTC data about one day after acquisition. There are arount 10-20 input scenes per day intersecting the bounding box of Norway. They are processed and aggregated into a daily coverage which is added as one slice to a leveled cube and a t-opt cube.

The followng subsections explain the workflow parameters and rules and the template requests.

#### Workflow parameters
                       
There are parameters for where to actually start processing (cursor), where to insert into the data cubes (day and corresponding frame number), whether there are days without data (gaps). They are specified at the beginning of the workflow script *okosat-olci-nrt.py*.

```python
# start and optionally stop of production, e.g. one season
# make sure cursor is not earlier than cube_sync_day
cursor = "2026-10-24"
cursor_stop = None
cursor_date = datetime.strptime(cursor[:10], "%Y-%m-%d")

# start of cube (frame number 0) or start of season with corresponding cube frame number
#cube_sync_day = "2016-04-25"
cube_sync_day = "2026-01-01"
cube_sync_date = datetime.strptime(cube_sync_day, "%Y-%m-%d")
cube_sync_frame = {
    "norge": 3331,
}

# days without data to skip insertion into the cube and continue with next day
irregular_gaps = {
    "norge": ["2026-01-01", "2026-01-02", "2026-01-03"],
}
```

There is a single region only with its geographic and metric coordinates in target projection UTM zone 33N. And there are parameters for one Sentinel-3 cycle of 27 days with a list of inputs, one list for the single region. The list saves the geographic query. The acquisitions are repeated in each cycle.

```python
# products to include determined once with a query for one cycle
regions = {
    "norge": ("POLYGON((2.375 71.950,32.550 71.950,32.550 57.650,2.375 57.650,2.375 71.950))",
              "EPSG:32633,POLYGON((-75600 7958700,1132200 7958700,1132200 6425700,-75600 6425700,-75600 7958700))"),
}
platforms = [ "A", "B" ]
# one file per region with the table of product identifiers for one cycle
cycle_table_pattern = "tables/okosat-olci-{}.cycle"
cycle_sync_day = "2025-05-05"
cycle_sync_date = datetime.strptime(cycle_sync_day, "%Y-%m-%d")
cycle_days = 27
```

Finally, there are several paths used for input determination or in requests. src_path on src_host is scanned for new inputs. Ingestion appends new entries to this file. 1l_root and l3_root are paths into the HDFS file system. cube_root is the target bucket location for the cubes. The precondition paths are used in rules for chaining sequential appends.

```python
# paths of inputs, intermediates, outputs
src_host = "calvalus-production4"
src_user = "cvop"
src_report = "/home/cvop/ing-inst/olcintc.passed"
l1_root = "/calvalus/eodata/OLCI_FR_L1/v2"
l3_root = "/calvalus/projects/okosat/l3-olci-0.8"
cube_root = "s3a://water-services/Norway"
cube_precondition_root = "/okosat-olci-cube"
t_opt_precondition_root = "/okosat-olci-t-opt-cube"
version = "0.8"
```

#### Workflow rules
                      
The second part of the workflow script first parameterises the request generator (RcubeMonitor). The main parameters are those for step concurrency. Each of the l3 steps have an internal concurrency of the number of inputs such that the 30 may be up to ~450 concurrent tasks. There are two additional function calls to initialise the filter by the cycle table and the chaining rules for cube generation.

```python
rm = RcubeMonitor(
    request="okosat-olci-nrt",
    types=[("okosat-olci-l3",30),("okosat-olci-cube",1),("okosat-olci-t-opt-cube",1)],
    logdir="log",
    script="okosat-step.py",
    polling="hjobs.py",
    period=30,
    simulation=False
)

rm.init_cycle_times(
    cycle_sync_date, cycle_days, cycle_table_pattern, regions, platforms
)
rm.init_cube_sync(
    cube_sync_date, cube_sync_frame, irregular_gaps, regions, cursor_date,
    [cube_precondition_root, t_opt_precondition_root]
)
```

The aggregator rule for processing and daily compositing collects all inputs filtered by the cycle filter parameterised above and runs the okosat-olci-l3 step. The request template and descrptor is explained in the next subsection. Processing parameters are date, region, polygon, grid, and version. Rule parameters are the time to wait for more inputs (half a day), an expected number of inputs (99, too high to be ever reached), time element and time format that parse the parenthesis of the precondition of each input to determine the day, the period (daily), two patterns to find out the date of an entry of the report and to find the previously processed inputs for a given date, and the chain tag shared with the cube requests to close and report the day after all steps for the day are done.

```python
# rule instance per region to sort daily inputs per region determined by relative orbit time offsets, and to process the complete day
for region in regions:
    rm.register_rule(
        RegionalAggregatorRule(
            rm,
            precondition=l1_root + "/..../../../S3._OL_1_EFR____(........).*.zip",
            step="okosat-olci-l3",
            postcondition=l3_root + "/" + region + "/%Y/%m/%d", 
            parameters=["date", "%Y-%m-%d", "region", region, "polygon", "'"+regions[region][0]+"'", "grid", "'"+regions[region][1]+"'", "version", version],
            expected_size=99,
            #time_threshold=120,
            time_threshold=43200,
            time_element="\\1",
            time_format="%Y%m%d",
            period=86400,
            report_pattern="okosat-step.py okosat-olci-l3 date (....-..-..)",
            done_pattern="okosat-step.py okosat-olci-l3 date {} .* version [^ ]* (.*) [^ ]*$",
            chain=region+"-%Y-%m-%d"  
        )
    )
```

The two cube rules are triggered after the L3 step for a day is done. It is an okosat-olci-cube step and an okosat-olci-t-opt-cube step. Each of the two has a post-condition that contains the date. The CubePatternRule adds a second pre-condition with the same string for the previous day. In case of gaps it will be the day before the gap instead. This ensures that the cube step for a day can only be run if the previous day's cube step is successfully finished. time_element, time_format, and chain have the same purpose as with the rule above.

```python
# rule to generate cube steps in sequential order, after processing
rm.register_rule(
    CubePatternRule(
        rm,
        precondition=l3_root + "/(.*)/(..../../..)",
        step="okosat-olci-cube",
        postcondition=f"{cube_precondition_root}/\\1/%Y/%m/%d",
        parameters=["date", "%Y-%m-%d", "region", "\\1", "version", version, "cube", cube_root, "prev"],
        time_element="\\2",
        time_format="%Y/%m/%d",
        chain="\\1-%Y-%m-%d"
    )
)
									  
# rule to generate t-opt cube steps in sequential order, after processing
rm.register_rule(
    CubePatternRule(
        rm,
        l3_root + "/(.*)/(..../../..)",
        "okosat-olci-t-opt-cube",
        f"{t_opt_precondition_root}/\\1/%Y/%m/%d",
        ["date", "%Y-%m-%d", "region", "\\1", "version", version, "cube", cube_root, "prev"],
        time_element="\\2", 
        time_format="%Y/%m/%d",
        chain="\\1-%Y-%m-%d"
    )
)
```
    
The trigger scans the src_report (.passed file) of ingestion for new enties. This works similar to a tail -f on the shell. There must be a password-less ssh to the host as user src_user by ssh key authentication. New files are filtered by the pattern and by begin and optionally end. Further filtering by the repeat cycle list is done in the aggregator rule above. The scan is updated every 5 minutes. The wait_for_completion call is an endless loop to wait for steps to finish, apply rules, and start steps with mature pre-conditions.

```python
# ingestion-based trigger for new inputs, generates events for aggregator rule above
# /calvalus/eodata/OLCI_FR_L1/v2/2025/07/14/S3B_OL_1_EFR____20250714T081737_20250714T082037_20250715T110007_0179_108_363_3600_MAR_O_NT_004.SEN3.zip
rm.register_trigger(
    RMonitor.RemoteFileTailTrigger(
        rm,
        host=src_host,
        user=src_user,
        path=src_report,
        period=300,
        begin=l1_root + "/" + cursor.replace("-", "/"),
        end=l1_root + "/" + cursor_stop.replace("-", "/") if cursor_stop else None,
        pattern=l1_root + "/..../../../S3._OL_1_EFR____.*.zip"
    )
)

rm.wait_for_completion(stop_if_idle=False)
```

#### Request templates

There is one request template for the Level 3 processing and aggregation step and one corresponding descriptor. The request selects the processor okosat-olci-l3 in package okosat-olci-1.1. The variable aggregation parameter is the target grid. All other parameters are constant for Okosat OLCI. They are specified in the descriptor below. Inputs are specified by ${input} which will be replaced by the comma-separated list of paths by the okosat-step.py implmentation (not shown here). The output directory (on Calvalus) is specified together with a pattern and a replacement to create nice file names for the daily L3 composites. The queue is specified to avoid that "default" is used.

```json
{
    "productionName"   : "Okosat OLCI L3 ${region} ${date}",
    "processor"        : "okosat-olci-1.1/okosat-olci-l3",
    "aggregationParameters" : {
        "parameters" : {
            "planetaryGrid" : "${grid}"
        }
    },
    
    "inputPath"        : "${input}",
    "dateRanges"       : "[${date}:${date}]",
    "regionGeometry"   : "${polygon}",
    "regionName"       : "${region}",

    "outputDir"        : "${output}",
    "outputVersion"    : "0.8",
    "outputFormat"     : "NetCDF4-BEAM",
    "outputRegex"      : "L3_(....)-(..)-(..)_.*",
    "outputReplacement" : "$1$2$3-P1D-L3-${region}-300m-v0.8",

    "queue"            : "cyano"
}
```

The descriptor *okosat-olci-l3-descriptor.json* specifies the processor okosat-olci in processor package okosat-olci-1.1 to be applied. The Calvalus wrapper shall not try to check intersection or subset the input or output. the aggregation parameters are complete except for the planetary grid that is specified with the request template above. They apply the quality_indicator flag to several variables and select the temporal contribution closer to the nadir line if there are overlapping contributions. There is a single reducer to allow formatting of the output within this single reducer without a separate formatting request. OkosatOlciL3Customizer cuts off auxiliary variables like number of observations and chooses adequate data types for the different output variables.

Processing settings allow for 35% failure to handle cases with 3 contributions where one of them in fact does not overlap. The test is bounding box against bounding box such that there are cases where the actual overlap is zero and processing fails. Memory is configured with 10 GB for processing, 7 GB for reading and sorting/streaming the input after processing (mainly no conflict as processing is done when this memory increases while the output is loaded), and 4 GB for the aggregation and output formatting. Group bc is authorised to use the processor.

The descriptor is stored in the processor package. It is cached by the Calvalus Gateway service.

```json
{
    "productionType"   : "l3-agg",
    "processorName"    : "okosat-olci",

    "checkintersection": "false",
    "inputSubsetting"  : "false",
    "outputSubsetting" : "false",

    "aggregationParameters" : {
        "parameters" : {
            "numRows" : "-300",
            "compositingType" : "MOSAICKING",
            "superSampling" : "1",
            "maskExpr" : "red > 0.0",
            "variables" : {
                "variable" : [ {
                    "name" : "centered",
                    "expr" : "quality_indicator == 1 ?  (7000 - abs(X - 3584)-abs(Y-2045)) : (7000 - abs(X - 3584)-abs(Y-2045)) * 0.0001"
                }, {
                    "name" : "CHL",
                    "expr" : "quality_indicator == 1 and CHL_ >= 0.0 ? CHL_ : NaN"
                }, {
                    "name" : "Turbidity",
                    "expr" : "quality_indicator == 1 and Turbidity_ >= 0.0 ? Turbidity_ : NaN"
                }, {
                    "name" : "adg",
                    "expr" : "quality_indicator == 1 and adg_ >= 0.0 ? adg_ : NaN"
                }, {
                    "name" : "SDD",
                    "expr" : "quality_indicator == 1 and SDD_ >= 0.0 ? SDD_ : NaN"
                }, {
                    "name" : "CHL_algo",
                    "expr" : "quality_indicator == 1 ? CHL_algo_ : 0"
                }, {
                    "name" : "Turbidity_algo",
                    "expr" : "quality_indicator == 1 ? Turbidity_algo_ : 0"
                }, {
                    "name" : "SDD_algo",
                    "expr" : "quality_indicator == 1 ? SDD_algo_ : 0"
                }, {
                    "name" : "TIME",
                    "expr" : "quality_indicator == 1 ? TIME_ : NaN"
                } ] },
            "aggregators" : {
                "aggregator" : [ {
                    "type" : "ON_MAX_SET",
                    "onMaxVarName" : "centered",
                    "setVarNames" : "CHL,Turbidity,adg,SDD,CHL_algo,Turbidity_algo,SDD_algo,TIME,red,green,blue"
                } ]
            }
        }
    },
    "maxReducers"      : "1",

    "formattingParameters" : {
	"parameters": {
	    "productCustomizer" : {
		"type": "OkosatOlciL3Customizer"
	    }
	}
    },

    "queue"            : "default",
    "failurePercent"   : "35",
    "attempts"         : "3",
    "timeout"          : "3600",
    "executableMemory" : "10240",
    "mapreduce.map.java.opts" : "-Xmx7168M",
    "aggregationMemory": "4096",
    
    "processorBundles" : "okosat-olci-1.1",
    "calvalus"         : "calvalus-2.29",
    "snap"             : "snap-9.7cv",

    "processorDescriptor": {
        "title": "Okosat water quality and OWT switching processor and aggregator for OLCI",
        "version": "1.1",
        "description": "Performs atmospheric correction with three different ANNs, determines OWT, switches between ANNs depending on OWT, reprojects to UTM grid",
        "authorisation": [ "group:bc" ],
        "inputProductTypes": [ "OLCI_L1B", "OL_1_EFR", "OL_1_ERR" ],
        "outputProductType": "Okosat_L3",
        "outputFormats": [ "NetCDF4", "NetCDF", "GeoTIFF", "BEAM-DIMAP" ],
        "outputBandDescriptor": {
            "CHL": { "title": "Chlorophyll concentration",
                        "type": "float" },
            "Turbidity": { "title": "Turbidity",
                        "type": "float" },
            "adg": { "title": "ADG",
                        "type": "float" },
            "SDD": { "title": "Secchi Disk Depth",
                        "type": "float" },
            "CHL_algo": { "title": "Chlorophyll concentration",
                        "type": "byte" },
            "Turbidity_algo": { "title": "Turbidity",
                        "type": "byte" },
            "SDD_algo": { "title": "SDD",
                        "type": "byte" },
            "TIME": { "title": "Time of day",
                        "type": "float" },
            "red": { "title": "TOA red",
                        "type": "float" },
            "green": { "title": "TOA green",
                        "type": "float" },
            "blue": { "title": "TOA blue",
                        "type": "float" }
        }
    }
}
```
  
The following two request templates extend the leveled cube and the t-opt cube respectively. They require the specification of the output cube in several parameters. This will be simplified in a later version. The main parameter is the frame number (and the cube root bucket path).

```json
{
    "productionName"    : "OKOSAT OLCI cube ${region} ${date}",
    "processor"         : "cubegen-2.0/xcube-extend",
    
    "processorCall"     : "extend-cube.py --chunksize_x 2048 --chunksize_y 2048 --names_not_to_be_written num_obs,num_passes,centered_mjd,centered_max,lat,lon --framenumber ${framenumber} ${cube}/okosat-s3-l3-Norway-v2.levels *.nc",
    
    "inputPath"         : "${input}/.*nc",
    "outputDir"         : "${cube}/okosat-s3-l3-Norway-v2.levels",
    "outputPattern"     : "-d okosat-s3-l3-Norway-v2.levels",
    
    "queue"             : "cyano"
}
```
  
```json
{
    "productionName"    : "Okosat OLCI t-opt cube ${region} ${date}",
    "processor"         : "cubegen-2.0/xcube-extend-t-opt",
    
    "processorCall"     : "extend-t-opt-cube.py --chunksize_x 128 --chunksize_y 128 --names_not_to_be_written num_obs,num_passes,centered_mjd,centered_max,lat,lon,red,green,blue --framenumber ${framenumber} ${cube}/okosat-s3-l3-Norway-v2-t_opt.zarr *.nc",

    "inputPath"         : "${input}/.*nc",
    "outputDir"         : "${cube}/okosat-s3-l3-Norway-v2-t_opt.zarr",
    
    "queue"             : "cyano"
}
```

### How to generate a new cube

Steps to generate a new cube are:

- Prepare the inputs, make sure they are on the same grid and have distinct time labels, make sure they contain the
  variables that shall be part of the cube, make sure the variables have metadata, in particular units
- Prepare the request for initial cube generation (see *Cube generation request* above), decide about levels or plain
  cube anld whether to add a t-opt cube, generate the table of inputs (see *Input tables as separate files* above),
  decide about variables to include or not to include.
- Prepare the target bucket, check that there is no cube with its bucket path, prepare credentials (see *Credentials*
  above), use *name*.levels for a leveled cube, *name*.zarr for a plain cube, and *name*-t-opt.zarr for a time-chunked
  cube.
- Prepare and run a small test with a table that contains a few inputs only, and a target cube name with the prefix
  *test-*. Submit the test request, monitor it, and analyse the result, e.g. by opening a viewer via a Jupyter notebook
  or by opening with xarray.
- Submit the large request, monitor progress

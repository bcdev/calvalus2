package com.bc.calvalus.ogcapiprocesses.model;

import java.util.List;

/**
 * OGC processList according to
 * <a href="https://schemas.opengis.net/ogcapi/processes/part1/1.0/openapi/schemas/processList.yaml">...</a>
 */
public class OGCProcessList {
    public List<OGCProcessSummary> processes;
    public List<OGCLink> links;
}

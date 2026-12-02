package com.bc.calvalus.ogcapiprocesses.model;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class OGCStatusInfo {
    public String processID;
    // single allowed value
    public String type = "process";
    public String jobID;
    public OGCJobStatus status;
    public String message;
    public String created;
    public String started;
    public String finished;
    public String updated;
    public Integer progress;
    public List<OGCLink> links;
}

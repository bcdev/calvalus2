package com.bc.calvalus.ogcapiprocesses;

import com.bc.calvalus.commons.CalvalusLogger;
import com.bc.calvalus.ogcapiprocesses.model.*;
import com.fasterxml.jackson.databind.node.*;
import org.apache.hadoop.mapred.JobStatus;
import org.apache.hadoop.mapreduce.TypeConverter;
import org.apache.hadoop.yarn.api.records.ApplicationReport;

import java.time.Instant;
import java.util.*;
import java.util.logging.Logger;

public class CalvalusToOGCProcessTranslator {
    private static final Logger LOG = CalvalusLogger.getLogger();
    public static OGCProcessDescription toOgcProcessDescription(CalvalusProcessorDescriptor calvalusDescriptor) {
        return toOgcProcessDescription(calvalusDescriptor, null);
    }

    public static OGCProcessDescription toOgcProcessDescription(CalvalusProcessorDescriptor calvalusDescriptor, String processId) {
        OGCProcessDescription ogcProcessDescription = new OGCProcessDescription();
        ogcProcessDescription.inputs = SharedParameterTranslator.sharedOgcInputs();
        for (Map.Entry<String, OGCInputDescription> entry : DescriptorParameterTranslator.translateDescriptorInputsToOgc(calvalusDescriptor).entrySet()) {
            ogcProcessDescription.inputs.putIfAbsent(entry.getKey(), entry.getValue());
        }

        // Output description
        // TODO still a dummy implementation
        OGCOutputDescription outputDescription = new OGCOutputDescription();
        ObjectNode outputSchema = JsonNodeFactory.instance.objectNode();
        //for (String outputBandName: calvalusDescriptor.outputBandDescriptor.keySet()) {
        //}

        ObjectNode outputProductSchema = outputSchema.putObject("outputProduct");
        outputProductSchema.put("title", "output");
        outputDescription.schema = outputSchema;
        ogcProcessDescription.outputs = new HashMap<>();
        ogcProcessDescription.outputs.put("output", outputDescription);


        ogcProcessDescription.id = processId;
        ogcProcessDescription.version = calvalusDescriptor.version;
        ogcProcessDescription.title = calvalusDescriptor.title;
        ogcProcessDescription.description = calvalusDescriptor.description;
        return ogcProcessDescription;
    }

    /**
     * Converts types specified in Calvalus processor descriptors to those allowed in OGC Process Descriptor Schemas:
     * <a href="http://schemas.opengis.net/ogcapi/processes/part1/1.0/openapi/schemas/schema.yaml">...</a>
     * @param type Type as declared in the Calvalus processor descriptor
     * @return a valid OGC schema type or null if none was found
     */

    public static OGCJobStatus getOgcJobStatus(JobStatus.State state) {
        switch (state) {
            case RUNNING:
                return OGCJobStatus.RUNNING;
            case SUCCEEDED:
                return OGCJobStatus.SUCCESSFUL;
            case FAILED:
                return OGCJobStatus.FAILED;
            case PREP:
                return OGCJobStatus.ACCEPTED;
            case KILLED:
                return OGCJobStatus.DISMISSED;
        }

        return null;
    }

    public static OGCProcessSummary processorToProcessSummary(Processor processor, String requestUrl) {
        OGCProcessSummary summary = new OGCProcessSummary();
        summary.id = processor.getFullName();
        summary.version = processor.getVersion();
        summary.jobControlOptions = new ArrayList<>();
        summary.jobControlOptions.add(OGCJobControlOption.ASYNC_EXECUTE);
        summary.outputTransmission = new ArrayList<>();
        summary.outputTransmission.add(OGCTransmissionMode.REFERENCE);
        summary.links = new ArrayList<>();
        OGCLink link = OGCLink.self(requestUrl + "/" + processor.getFullName());
        link.title = "Process description";
        summary.links.add(link);

        return summary;
    }

    public static OGCStatusInfo applicationReportToJobStatus(ApplicationReport applicationReport) {
        String jobID = TypeConverter.fromYarn(applicationReport.getApplicationId()).toString();

        // TODO consider if the mapping is different, now that we have both states
        JobStatus.State state = TypeConverter.fromYarn(applicationReport.getYarnApplicationState(), applicationReport.getFinalApplicationStatus());
        OGCJobStatus ogcJobStatus = CalvalusToOGCProcessTranslator.getOgcJobStatus(state);
        if (ogcJobStatus == null) {
            throw new IllegalArgumentException("OGC Job status for jobID '" + jobID + "' is null, hadoop Job status: " + state + " with run state: " + state);
        }

        OGCStatusInfo statusInfo = new OGCStatusInfo();
        statusInfo.status = ogcJobStatus;
        statusInfo.jobID = jobID;
        statusInfo.created = formatEpochMilli(applicationReport.getSubmitTime());
        statusInfo.started = formatEpochMilli(applicationReport.getLaunchTime());
        statusInfo.finished = formatEpochMilli(applicationReport.getFinishTime());
        statusInfo.updated = Instant.now().toString();
        statusInfo.progress = (int) (applicationReport.getProgress() * 100);

        return statusInfo;

    }

    public static String formatEpochMilli(long epochMilli) {
        return epochMilli == 0 ? null : Instant.ofEpochMilli(epochMilli).toString();
    }
}

package com.bc.calvalus.ogcapiprocesses;

import com.bc.calvalus.commons.CalvalusLogger;
import com.bc.calvalus.commons.DateUtils;
import com.bc.calvalus.ogcapiprocesses.model.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.*;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.commons.lang.NotImplementedException;
import org.apache.hadoop.mapred.JobStatus;

import java.io.IOException;
import java.io.InputStream;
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

    public static OGCJobStatus getOgcJobStatus(JobStatus hadoopJobStatus) {
        JobStatus.State hadoopJobStatusEnum = hadoopJobStatus.getState();
        switch (hadoopJobStatusEnum) {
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
}

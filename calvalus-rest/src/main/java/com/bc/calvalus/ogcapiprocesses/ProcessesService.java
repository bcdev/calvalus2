package com.bc.calvalus.ogcapiprocesses;

import com.bc.calvalus.commons.CalvalusLogger;
import com.bc.calvalus.ogcapiprocesses.model.*;
import com.bc.calvalus.production.cli.CalvalusHadoopConnection;
import com.bc.calvalus.production.cli.CalvalusHadoopParameters;
import com.bc.calvalus.production.cli.CalvalusHadoopRequestConverter;
import com.bc.calvalus.production.util.DescriptorUtils;
import com.bc.calvalus.upload.Utils;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.jersey.api.NotFoundException;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RunningJob;

import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.SecurityContext;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;

@Path("processes")
public class ProcessesService {

    private static final Logger LOG = CalvalusLogger.getLogger();
    private static final String PACKAGE_SEPARATOR = "~";
    private static final String PRODUCTION_TYPE_DIR = "production-types";

    @GET
    @Produces({MediaType.APPLICATION_JSON})
    public Response list(
            @Context HttpServletRequest request,
            @Context SecurityContext securityContext,
            @Context ServletContext context
    ) {
        try {
            final String username = Utils.getUserName(request, context);
            final String[] userRoles = Utils.getUserRoles(request);
            final String requestUrl = request.getRequestURL().toString();
            final String serviceName = Paths.get(requestUrl).subpath(2, 3).toString();  // TODO check path
            final String catalinaHome = System.getProperty("catalina.home");
            final String serviceDir = catalinaHome + "/content/" + serviceName;
            // TODO Can be initialized once for the service, as the serviceDir is constant
            final ProcessorRepository processorRepository = new ProcessorRepository(serviceDir);

            OGCProcessList processList = new OGCProcessList();
            processList.processes = new ArrayList<>();
            processList.links = new ArrayList<>();

            for (Processor processor : processorRepository.getProcessors(username, userRoles, true)) {
                processList.processes.add(CalvalusToOGCProcessTranslator.processorToProcessSummary(processor, requestUrl));
            }

            OGCLink self = OGCLink.self(requestUrl);
            processList.links.add(self);
            return Response.ok(processList).build();
        } catch (Exception e) {
            LOG.log(Level.SEVERE, e.getMessage(), e);
            throw new WebApplicationException(e,
                    Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                            .entity(e.getMessage())
                            .type(MediaType.TEXT_PLAIN)
                            .build());
        }
    }

    @GET
    @Path("/{packageTildeName}")
    @Produces({ MediaType.APPLICATION_JSON })
    public Response show(
            @PathParam("packageTildeName") String pkgAndName,
            @Context HttpServletRequest request,
            @Context SecurityContext securityContext,
            @Context ServletContext context
    ) throws NotFoundException {

        try {
            final Processor processor = Processor.fromFullName(pkgAndName);
            final String username = Utils.getUserName(request, context);
            final String[] userRoles = Utils.getUserRoles(request);
            final String requestUrl = request.getRequestURL().toString();
            final String serviceName = Paths.get(requestUrl).subpath(2, 3).toString();  // TODO check path
            final String catalinaHome = System.getProperty("catalina.home");
            final String serviceDir = catalinaHome + "/content/" + serviceName;

            // TODO Can be initialized once for the service, as the serviceDir is constant
            final ProcessorRepository processorRepository = new ProcessorRepository(serviceDir);

            // read from cache
            CalvalusProcessorDescriptor descriptor = processorRepository.readDescriptor(processor, new File(serviceDir), username, userRoles);
            if (descriptor == null) {
                return Response.status(Response.Status.NOT_FOUND)
                        .entity("processor descriptor  " + processor.getPackageName() + "/" + processor.getName() + " not found in cache")
                        .build();
            }

            OGCProcessDescription ogcProcessDescription =
                    CalvalusToOGCProcessTranslator.toOgcProcessDescription(descriptor, pkgAndName);
            return Response.ok(ogcProcessDescription).build();
        } catch (Exception e) {
            LOG.log(Level.SEVERE, e.getMessage(), e);
            throw new WebApplicationException(e,
                    Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                            .entity(e.getMessage())
                            .type(MediaType.TEXT_PLAIN)
                            .build());
        }
    }

    @POST
    @Path("/{packageTildeName}/execution")
    @Produces({ MediaType.APPLICATION_JSON })
    public Response submit(
            @PathParam("packageTildeName") String pkgAndName,
        @Context HttpServletRequest request,
        @Context ServletContext context,
        OGCExecuteRequest requestContent
    ) {
        try {
            final Processor processor = Processor.fromFullName(pkgAndName);
            final String username = Utils.getUserName(request, context);
            final String[] userRoles = Utils.getUserRoles(request);
            final String catalinaHome = System.getProperty("catalina.home");
            final CalvalusHadoopConnection hadoopConnection = new CalvalusHadoopConnection(username);
            final DescriptorUtils.RoleMatcher roleMatcher = new DescriptorUtils.RoleMatcher(username, userRoles);
            final String requestUrl = request.getRequestURL().toString();
            final String serviceName = Paths.get(requestUrl).subpath(2, 3).toString();  // TODO check path
            final String serviceDir = catalinaHome + "/content/" + serviceName;
            final ProcessorRepository processorRepository = new ProcessorRepository(serviceDir);

            ObjectMapper jsonParser = new ObjectMapper();
            jsonParser.configure(JsonParser.Feature.ALLOW_COMMENTS, true);
            jsonParser.configure(JsonParser.Feature.ALLOW_BACKSLASH_ESCAPING_ANY_CHARACTER, true);
            // TODO Can be initialized once for the service, as the serviceDir is constant
            CalvalusProcessorDescriptor descriptor = processorRepository.readDescriptor(processor, new File(serviceDir), username, userRoles);
            if (descriptor == null) {
                return Response.status(Response.Status.NOT_FOUND)
                        .entity("processor descriptor  " + processor.getDescriptorPath(serviceDir) + " not found in cache")
                        .build();
            }

            final CalvalusHadoopRequestConverter requestConverter = new CalvalusHadoopRequestConverter(
                    hadoopConnection,
                    username,
                    roleMatcher,
                    catalinaHome + "/content/" + PRODUCTION_TYPE_DIR,
                    processor.getPackageDir(serviceDir).toString()
            );

            LOG.info("processorDescriptor path: " + processor.getDescriptorPath(serviceDir));

            // read Calvalus configuration
            final File calvalusConfigPath = new File(catalinaHome + "/content/" + serviceName + "/calvalus.properties");
            final Properties calvalusConfig = CalvalusHadoopRequestConverter.collectConfigParameters(calvalusConfigPath);

            // parameters shared by all processors
            Map<String, Object> calvalusRequest = SharedParameterTranslator.sharedCalvalusInputs(requestContent.inputs);

            // parameters specific to the processor
            calvalusRequest.putAll(SharedParameterTranslator.remainingCalvalusInputs(requestContent.inputs));
            calvalusRequest.put("processor", processor.getName());

            for (Map.Entry<String, Object> entry :  calvalusRequest.entrySet()) {
                LOG.info("calvalusRequest: " + entry.getKey() + " -> " + entry.getValue());
            }

            final CalvalusHadoopParameters hadoopParameters = requestConverter.collectParameters(
                    calvalusRequest,
                    null,
                    calvalusConfig
            );

            // convert into JobConf, install processor packages, prepare output directory, and submit job
            final JobConf jobConf = requestConverter.createJob(hadoopParameters, null);
            if (Boolean.parseBoolean(jobConf.get("overwrite", "false"))) {
                hadoopConnection.deleteOutputDir(jobConf);
            }
            final RunningJob runningJob = hadoopConnection.submitJob(jobConf);

            // return job ID
            LOG.info("Production successfully ordered with ID " + runningJob.getID());
            OGCStatusInfo statusInfo = new OGCStatusInfo();
            statusInfo.jobID = String.valueOf(runningJob.getID());
            statusInfo.processID = processor.getFullName();
            statusInfo.status = OGCJobStatus.ACCEPTED;
            return Response.ok(statusInfo).build();

        } catch (Exception e) {
            LOG.log(Level.SEVERE, e.getMessage(), e);
            throw new WebApplicationException(e,
                    Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                            .entity(e.getMessage())
                            .type(MediaType.TEXT_PLAIN)
                            .build());
        }
    }

    private static String readFileContent(String localPath) throws IOException {
        final StringBuilder accu = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new FileReader(localPath))) {
            String line;
            while ((line = reader.readLine()) !=null){
                accu.append(line);
                accu.append("\n");
            }
        }
        return String.valueOf(accu);
    }
}
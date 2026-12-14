package com.bc.calvalus.ogcapiprocesses;

import com.bc.calvalus.commons.CalvalusLogger;
import com.bc.calvalus.ogcapiprocesses.model.OGCJobList;
import com.bc.calvalus.ogcapiprocesses.model.OGCLink;
import com.bc.calvalus.ogcapiprocesses.model.OGCStatusInfo;
import com.bc.calvalus.production.cli.CalvalusHadoopConnection;
import com.bc.calvalus.production.cli.CalvalusHadoopParameters;
import com.bc.calvalus.production.cli.CalvalusHadoopRequestConverter;
import com.bc.calvalus.upload.Utils;
import org.apache.hadoop.yarn.api.records.ApplicationReport;
import org.apache.hadoop.yarn.exceptions.ApplicationNotFoundException;

import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.SecurityContext;
import java.io.File;
import java.lang.reflect.UndeclaredThrowableException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;

@Path("jobs")
public class JobsService {
    private static final Logger LOG = CalvalusLogger.getLogger();
    private static final String PRODUCTION_TYPE_DIR = "production-types";

    @GET
    //@Produces({MediaType.APPLICATION_JSON})
    public Response list(
        @Context HttpServletRequest request,
        @Context SecurityContext securityContext,
        @Context ServletContext context
    ) {
        try {
            final String requestUrl = request.getRequestURL().toString().replaceAll("/$", "");
            final String username = Utils.getUserName(request, context);
            LOG.info("user: " + username);
            final String catalinaHome = System.getProperty("catalina.home");
            final String serviceName = Paths.get(requestUrl).subpath(2, 3).toString();  // TODO check path
            final File calvalusConfigPath = new File(catalinaHome + "/content/" + serviceName + "/calvalus.properties");
            final Properties calvalusConfig = CalvalusHadoopRequestConverter.collectConfigParameters(calvalusConfigPath);
            final CalvalusHadoopConnection hadoopConnection = new CalvalusHadoopConnection(username);
            final CalvalusHadoopRequestConverter requestConverter = new CalvalusHadoopRequestConverter(
                    hadoopConnection,
                    username,
                    null,
                    catalinaHome + "/content/" + PRODUCTION_TYPE_DIR,
                    null
            );
            final CalvalusHadoopParameters hadoopParameters = requestConverter.collectParameters(
                    null,
                    null,
                    calvalusConfig
            );
            hadoopConnection.createYarnClient(hadoopParameters);
            List<ApplicationReport> hadoopAppReports = hadoopConnection.getApplicationsOfUser(username);
            OGCJobList jobList = new OGCJobList();
            jobList.jobs = new ArrayList<>();;
            jobList.links = new ArrayList<>();;

            for (ApplicationReport applicationReport : hadoopAppReports) {
                OGCStatusInfo statusInfo = CalvalusToOGCProcessTranslator.applicationReportToJobStatus(applicationReport);
                jobList.jobs.add(statusInfo);
                OGCLink link  = new OGCLink();
                link.href = requestUrl + "/" + statusInfo.jobID;
                link.rel = "status";
                link.type = MediaType.APPLICATION_JSON;
                link.title = "Status of job " + statusInfo.jobID;
                jobList.links.add(link);
            }

            OGCLink self = OGCLink.self(requestUrl);
            jobList.links.add(self);

            return Response.ok(jobList).type(MediaType.APPLICATION_JSON).build();
        } catch (Exception e) {
            LOG.log(Level.SEVERE, e.getMessage(), e);
            return Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                    .type(MediaType.TEXT_PLAIN)
                    .entity(e.getMessage())
                    .build();
        }
    }

    @GET
    @Path("/{jobID}")
    @Produces({MediaType.APPLICATION_JSON})
    public Response show(
            @Context HttpServletRequest request,
            @Context ServletContext context,
            @PathParam("jobID") String jobID
    ) {
        CalvalusHadoopConnection hadoopConnection = null;
        try {
            final String requestUrl = request.getRequestURL().toString();
            final String username = Utils.getUserName(request, context);
            final String catalinaHome = System.getProperty("catalina.home");
            hadoopConnection = new CalvalusHadoopConnection(username);
            final String serviceName = Paths.get(requestUrl).subpath(2, 3).toString();  // TODO check path
            final File calvalusConfigPath = new File(catalinaHome + "/content/" + serviceName + "/calvalus.properties");
            final Properties calvalusConfig = CalvalusHadoopRequestConverter.collectConfigParameters(calvalusConfigPath);
            LOG.info("Loaded calvalus config");
            final CalvalusHadoopRequestConverter requestConverter = new CalvalusHadoopRequestConverter(
                    hadoopConnection,
                    username,
                    null,
                    catalinaHome + "/content/" + PRODUCTION_TYPE_DIR,
                    null
            );
            final CalvalusHadoopParameters hadoopParameters = requestConverter.collectParameters(
                    null,
                    null,
                    calvalusConfig
            );
            LOG.info("Creating job client");
            hadoopConnection.createYarnClient(hadoopParameters);
            final ApplicationReport appReport;
            try {
                appReport = hadoopConnection.getApplicationReport(jobID);
            } catch (ApplicationNotFoundException | UndeclaredThrowableException  e) {
                return noSuchJob(jobID);
            }
            if (!username.equals(appReport.getUser())) {
                return noSuchJob(jobID);
            }
            OGCStatusInfo statusInfo = CalvalusToOGCProcessTranslator.applicationReportToJobStatus(appReport);
            statusInfo.links = new ArrayList<>(Collections.singleton(OGCLink.self(requestUrl)));

            LOG.info("Done");
            return Response.ok(statusInfo).type(MediaType.APPLICATION_JSON).build();
        } catch (Exception e) {
            LOG.severe(e.getMessage());
            LOG.log(Level.SEVERE, "failed", e);
            return Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                    .type(MediaType.TEXT_PLAIN)
                    .entity(e.getMessage())
                    .build();
        } finally {
            if (hadoopConnection != null) {
                hadoopConnection.close();
            }
        }
    }

    private Response noSuchJob(String jobId) {
        return Response.status(Response.Status.NOT_FOUND).type(MediaType.APPLICATION_JSON).entity("{\"message\": \"Job '" + jobId + "' does not exist\"}").build();
    }
}
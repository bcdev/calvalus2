package com.bc.calvalus.ogcapiprocesses;

import com.bc.calvalus.commons.CalvalusLogger;
import com.bc.calvalus.ogcapiprocesses.model.CalvalusFullProcessorDescriptor;
import com.bc.calvalus.ogcapiprocesses.model.CalvalusProcessorDescriptor;
import com.bc.calvalus.production.util.DescriptorUtils;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.*;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * TODO api doc
 * - The service has one instance so that available processors are shared
 * - All access operations are guarded by user / role checks
 */
public class ProcessorRepository {

    // Capabilities:
    // load process (load to cache if necessary), check access rights
    // list available processors
    // get descriptor for process (if accessible)

    private static final Logger LOG = CalvalusLogger.getLogger();
    private final Set<Processor> processors;
    private final String localProcessorPackageDir;
    private final ObjectMapper parser = new ObjectMapper();
    public final String DESCRIPTOR_SUFFIX = "-descriptor.json";

    public ProcessorRepository(String localProcessorPackageDir) {
        this.localProcessorPackageDir = localProcessorPackageDir;
        processors = new HashSet<>();
    }

    private  void reloadLocalProcessors() {
        final File[] processorPackageDirs = new File(localProcessorPackageDir).listFiles(
                (File file, String name) -> new File(file, name).isDirectory()
        );
        if  (processorPackageDirs == null) {
            return;
        }
        for (File processorPackageDir : processorPackageDirs) {
            final String[] processorDescriptorFilenames = processorPackageDir.list(
                    (File _file, String name) -> Processor.isProcessorDescriptorFilename(name)
            );
            if (processorDescriptorFilenames == null) {
                continue;
            }
            for (String filename : processorDescriptorFilenames) {
                final String packageName = processorPackageDir.getName();
                final Processor processor = Processor.fromDescriptorFilename(packageName, filename);
                processors.add(processor);
            }
        }

    }

    public List<Processor> getProcessors(String username, String[] userRoles, boolean reload) {
        if (reload) {
            reloadLocalProcessors();
        }
        return getProcessors(username, userRoles);

    }
    public List<Processor> getProcessors(String username, String[] userRoles) {
       final DescriptorUtils.RoleMatcher roleMatcher = new DescriptorUtils.RoleMatcher(username, userRoles);
       List<Processor> allowedProcessors = new ArrayList<>();
       for (Processor processor : processors) {
           if (isProcessAvailableToUser(processor, roleMatcher)) {
               allowedProcessors.add(processor);
           }
       }
       return allowedProcessors;
    }

    public boolean isProcessAvailableToUser(Processor processor, DescriptorUtils.RoleMatcher roleMatcher) {
        try {
            return roleMatcher.matches(processor.getPackageDir(localProcessorPackageDir), processor.getDescriptorFilename());
        } catch (IOException e) {
            LOG.fine("Could not open processorDescriptor: " + processor.toString() + " (counted as unavailable) ");
            return false;
        }
    }
    public boolean isProcessAvailableToUser(Processor processor, String username, String[] userRoles) {
        final DescriptorUtils.RoleMatcher roleMatcher = new DescriptorUtils.RoleMatcher(username, userRoles);
        return isProcessAvailableToUser(processor, roleMatcher);
    }

    public CalvalusProcessorDescriptor getProcessorDescriptor(Processor processor, String username, String[] userRoles) {
        return null;
    }

    public List<CalvalusProcessorDescriptor> getAllProcessorDescriptors(String username, String[] userRoles) {
        List<CalvalusProcessorDescriptor> processorDescriptorList = new  ArrayList<>();
        for (Processor processor : getProcessors(username, userRoles)) {
            processorDescriptorList.add(getProcessorDescriptor(processor, username, userRoles));
        }
        return processorDescriptorList;
    }

    public String getLocalProcessorPackageDir() {
        return localProcessorPackageDir;
    }

    public CalvalusProcessorDescriptor readDescriptor(Processor processor, File root, String username, String[] userRoles) throws FileNotFoundException, IOException {
        final DescriptorUtils.RoleMatcher roleMatcher = new DescriptorUtils.RoleMatcher(username, userRoles);
        BufferedReader reader = new BufferedReader(new FileReader(processor.getDescriptorPath(root)));
        String descriptorContent = reader.lines().collect(Collectors.joining(System.lineSeparator()));
        if (!roleMatcher.matches(descriptorContent)) {
            return null;
        }

        CalvalusFullProcessorDescriptor descriptor = parser.readValue(descriptorContent, CalvalusFullProcessorDescriptor.class);
        return descriptor.processorDescriptor;
    }
}

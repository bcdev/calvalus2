package com.bc.calvalus.ogcapiprocesses;

import java.io.File;

public class Processor {
    private final String name;
    private final String packageName;
    public static final String DESCRIPTOR_SUFFIX = "-descriptor.json";
    private static final String PACKAGE_SEPARATOR = "~";

    public Processor(String packageName, String name) {
        this.name = name;
        this.packageName = packageName;
    }

    public static Processor fromDescriptorFilename(String packageName, String descriptorFilename) {
        return new Processor(packageName, nameFromDescriptorFilename(descriptorFilename));
    }

    public static Processor fromFullName(String fullName) {
        final int pos = fullName.indexOf(PACKAGE_SEPARATOR);
        if (pos == -1) {
            throw new IllegalArgumentException("Invalid package name " + fullName + ". Expected format <package>" + PACKAGE_SEPARATOR + "<processorName>");
        }
        final String pkg = fullName.substring(0, pos);
        final String name = fullName.substring(pos + 1);
        return new Processor(pkg, name);
    }

    public String getVersion() {
        return packageName.substring(packageName.lastIndexOf('-')+1);
    }

    public String getName() {
        return name;
    }

    // TODO naming vs getName
    public String getFullName() {
        return packageName + PACKAGE_SEPARATOR + name;
    }

    public String getDescriptorFilename() {
        return name + DESCRIPTOR_SUFFIX;
    }

    public String getPackageName(boolean stripVersion) {
        if (stripVersion) {
            return packageName.substring(0, packageName.lastIndexOf('-'));
        } else {
            return packageName;
        }
    }

    public File getPackageDir(File root) {
        return new File(root, packageName);
    }

    public File getPackageDir(String root) {
        return new File(root, packageName);
    }

    public File getDescriptorPath(File root) {
        return new File(root, packageName + "/" + getDescriptorFilename());
    }

    public File getDescriptorPath(String root) {
        return new File(root, packageName + "/" + getDescriptorFilename());
    }

    public String getPackageName() {
        return getPackageName(false);
    }

    public static String nameFromDescriptorFilename(String descriptorFilename) {
        return descriptorFilename.substring(0, descriptorFilename.length() - DESCRIPTOR_SUFFIX.length());
    }

    public static boolean isProcessorDescriptorFilename(String filename) {
        return filename.endsWith(DESCRIPTOR_SUFFIX);
    }
}

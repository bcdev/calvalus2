package com.bc.calvalus.ogcapiprocesses;

import com.bc.calvalus.commons.DateUtils;
import com.bc.calvalus.ogcapiprocesses.model.OGCInputDescription;
import com.bc.calvalus.processing.JobConfigNames;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.commons.lang.NotImplementedException;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.GeometryFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.*;

public class SharedParameterTranslator {
    public final static String INPUT_PRODUCT = "inputProduct";
    public final static String BBOX = "bbox";
    public final static String DATE_RANGE = "date_range";

    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();
    private static final Set<String> PROCESSED_PARAMETERS = Collections.singleton(INPUT_PRODUCT);
    private static final Set<String> ADDED_PARAMETERS = new HashSet<>(Arrays.asList(
            JobConfigNames.DATE_RANGES,
            JobConfigNames.REGION_GEOMETRY
    ));

    public static Map<String, OGCInputDescription> sharedOgcInputs() {
        ObjectMapper yaml = new ObjectMapper(new YAMLFactory());
        Map<String, OGCInputDescription> inputs = new LinkedHashMap<>();
        inputs.put(INPUT_PRODUCT, productInput(yaml));
        inputs.put(JobConfigNames.OUTPUT_DIR, outputDirInput(yaml));
        return inputs;
    }

    public static Map<String, Object> sharedCalvalusInputs(Map<String, JsonNode> inputs) {
        HashMap<String, Object> parameters = new LinkedHashMap<>();
        if (inputs == null || inputs.isEmpty()) return parameters;

        // input product
        JsonNode inputProduct = inputs.get(INPUT_PRODUCT);
        InputSelectionStrategy strategy = getSelectionStrategy(inputProduct);

        switch (strategy) {
            case MAP_AND_TIME_RANGE:
                parameters.putAll(translateMapTimeRangeInputProduct(inputProduct.get(BBOX), inputProduct.get(DATE_RANGE)));
                break;
            case IDENTIFIER:
                throw new NotImplementedException("Product input by identifier is not yet supported");
        }

        // constants
        parameters.put("productionType", "processing");

        return parameters;
    }

    public static Map<String, Object> remainingCalvalusInputs(Map<String, JsonNode> inputs) {
        Map<String, Object> out = new HashMap<>();
        for (String key: inputs.keySet()) {
            if (! PROCESSED_PARAMETERS.contains(key)) {
                out.put(key, inputs.get(key).asText());
            }
        }
        return out;
    }

    private static OGCInputDescription productInput(ObjectMapper yaml) {
        JsonNode schema = readSchema("/schemas/input-product.yml", "/calvalus_input/schema", yaml);
        return OGCInputDescription.withSchema(schema);
    }

    private static OGCInputDescription outputDirInput(ObjectMapper yaml) {
        JsonNode schema = readSchema("/schemas/output-dir.yml", null, yaml);
        return OGCInputDescription.withSchema(schema);
    }
    /**
     * Constructs the schema for calvalus product input.
     * The schema is static, the "$ref" entries in the schema are resolved.
     * @return OpenAPI schema for calvalus product selection
     */
    private static JsonNode readSchema(String schemaPath, String schemaRoot, ObjectMapper yaml) {
        if (yaml == null) {
            yaml = new ObjectMapper(new YAMLFactory());
        }
        JsonNode schema;
        try (InputStream in = OpenApiRefResolver.class.getResourceAsStream(schemaPath)) {
            JsonNode root = yaml.readTree(in);
            if (schemaRoot == null) {
                schema = root;
            } else {
                schema = OpenApiRefResolver.resolve(root.at(schemaRoot), root);
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        return schema;
    }

    private static InputSelectionStrategy getSelectionStrategy(JsonNode inputProduct) {
        if (inputProduct == null) {
            throw new IllegalArgumentException("inputProduct is null");
        }
        if (inputProduct.has("bbox")) {
            return InputSelectionStrategy.MAP_AND_TIME_RANGE;
        } else if (inputProduct.has("identifier")) {
            return InputSelectionStrategy.IDENTIFIER;
        } else {
            throw new IllegalArgumentException("Unknown input selection strategy for inputProduct: " + inputProduct);
        }
    }

    private static Map<String, Object> translateMapTimeRangeInputProduct(JsonNode bbox, JsonNode dateRange) {
        // Bbox parameter order: x1,y1,x2,y2. envelope order: x1, x2, y1, y2
        HashMap<String, Object> parameters = new HashMap<>();
        Envelope envelope = new Envelope(bbox.get(0).asDouble(), bbox.get(2).asDouble(), bbox.get(1).asDouble(), bbox.get(3).asDouble());
        String bboxWkt = GEOMETRY_FACTORY.toGeometry(envelope).toText();
        // TODO only single date range supported. Ignores time.
        final String startTime = dateRange.get("start_time").asText().substring(0, DateUtils.DATE_FORMAT_STRING.length());
        final String stopTime = dateRange.get("stop_time").asText().substring(0, DateUtils.DATE_FORMAT_STRING.length());
        final String dateRanges = "[" + startTime + ":" + stopTime + "]";
        parameters.put(JobConfigNames.REGION_GEOMETRY, bboxWkt);
        parameters.put(JobConfigNames.DATE_RANGES, dateRanges);
        return parameters;
    }

    enum InputSelectionStrategy {
        MAP_AND_TIME_RANGE,
        IDENTIFIER,
    }
}

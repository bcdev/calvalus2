package com.bc.calvalus.ogcapiprocesses;

import com.bc.calvalus.ogcapiprocesses.model.CalvalusParameterDescriptor;
import com.bc.calvalus.ogcapiprocesses.model.CalvalusProcessorDescriptor;
import com.bc.calvalus.ogcapiprocesses.model.OGCInputDescription;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.*;

import java.util.HashMap;
import java.util.Map;

public class DescriptorParameterTranslator {
    public static Map<String, OGCInputDescription> translateDescriptorInputsToOgc(CalvalusProcessorDescriptor descriptor) {
        HashMap<String, OGCInputDescription> inputDescriptions = new HashMap<>();
        for (String key: descriptor.parameterDescriptor.keySet()) {
            CalvalusParameterDescriptor parameterEntry = descriptor.parameterDescriptor.get(key);
            OGCInputDescription input = new OGCInputDescription();

            input.schema = createSchemaFromParameter(parameterEntry.type, parameterEntry.defaultValue);
            inputDescriptions.put(key, input);
        }
        return inputDescriptions;
    }

    private static ObjectNode createSchemaFromParameter(String type, String defaultValue) {
        ObjectMapper objectMapper = new ObjectMapper();

        ObjectNode schema = objectMapper.createObjectNode();
        String schemaType = convertCalvalusToOgcSchemaType(type);
        schema.put("type", schemaType);
        if (defaultValue != null) {
            schema.set("default", convert(TextNode.valueOf(defaultValue), schemaType));
        }

        return schema;
    }

    public static JsonNode convert(JsonNode value, String type) {
        if (value == null || value.isNull() || type == null) {
            return value;
        }
        try {
            switch (type) {
                case "integer":
                    return IntNode.valueOf(Integer.parseInt(value.asText()));
                case "number":
                    return DoubleNode.valueOf(Double.parseDouble(value.asText()));
                case "boolean":
                    return BooleanNode.valueOf(Boolean.parseBoolean(value.asText()));
                default:
                    return value;
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Default value '" + value.asText() + "' is not valid for type '" + type + "'", e
            );
        }
    }

    public static String convertCalvalusToOgcSchemaType(String type) {
        switch (type) {
            case "array":
                return "array";
            case "boolean":
                return "boolean";
            case "integer":
            case "int":
                return "integer";
            case "number":
            case "float":
                return "number";
            case "object":
                return "object";
            case "string":
            case "enum":
                return "string";
            default:
                return null;
        }
    }

}

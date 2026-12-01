package org.epics.archiverappliance.data;

import edu.stanford.slac.archiverappliance.plain.pb.PBFileInfo;
import org.epics.archiverappliance.config.ArchDBRTypes;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class ByteBufSampleValueTest {
    @Test
    void unpacksPersistedV4GenericPayload() throws Exception {
        Path fixture = Path.of(getClass().getClassLoader()
                .getResource("generic-data/test.pb")
                .toURI());
        PBFileInfo fileInfo = new PBFileInfo(fixture);

        assertEquals(ArchDBRTypes.DBR_V4_GENERIC_BYTES, fileInfo.getType());
        ByteBufSampleValue sampleValue = assertInstanceOf(
                ByteBufSampleValue.class, fileInfo.getLastEvent().getSampleValue());

        JSONObject unpacked = assertInstanceOf(JSONObject.class, JSONValue.parse(sampleValue.toJSONString()));
        JSONObject value = assertInstanceOf(JSONObject.class, unpacked.get("value"));
        JSONArray column = assertInstanceOf(JSONArray.class, value.get("Col0"));
        assertEquals(42, column.size());
        assertEquals(1.0, column.get(0));
        assertEquals(42.0, column.get(41));
    }
}

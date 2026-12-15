import com.amazonaws.services.schemaregistry.common.configs.GlueSchemaRegistryConfiguration;
import com.amazonaws.services.schemaregistry.deserializers.GlueSchemaRegistryDeserializerDataParser;
import com.amazonaws.services.schemaregistry.serializers.SerializationDataEncoder;
import com.amazonaws.services.schemaregistry.utils.AWSSchemaRegistryConstants.COMPRESSION;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;

// The AWS library writes and parses the envelope. No SDK client or credentials.
class Fixtures {
    public static void main(String[] args) {
        var reader = GlueSchemaRegistryDeserializerDataParser.getInstance();
        var id = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        var hex = HexFormat.of();
        var input = new Scanner(System.in);
        boolean verify = args.length > 0;
        for (var mode : List.of(COMPRESSION.NONE, COMPRESSION.ZLIB)) {
            var config = new GlueSchemaRegistryConfiguration("us-east-1");
            config.setCompressionType(mode);
            var writer = new SerializationDataEncoder(config);
            for (var data : List.of(new byte[0], new byte[]{0, -1, 127, -128},
                    "order".repeat(64).getBytes(StandardCharsets.US_ASCII))) {
                var frame = verify ? hex.parseHex(input.nextLine()) : writer.write(data, id);
                var buffer = ByteBuffer.wrap(frame);
                if (!id.equals(reader.getSchemaVersionId(buffer))
                        || reader.isCompressionEnabled(buffer) != (mode == COMPRESSION.ZLIB)
                        || !Arrays.equals(data, reader.getPlainData(buffer))) {
                    throw new AssertionError(mode + " length " + data.length);
                }
                if (!verify) System.out.printf("%s\t%s\t%s\t%s%n",
                        mode, id, hex.formatHex(data), hex.formatHex(frame));
            }
        }
        if (verify && input.hasNextLine()) throw new AssertionError("extra Rust frame");
    }
}

package dcdr.s3replay.core;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

/** Ceph RGW / S3 access via AWS SDK v2. Uses only ListObjectsV2, GetObject and HeadObject. */
public final class S3ObjectStore implements ObjectStore {

    private final S3Client s3;
    private final String bucket;

    public S3ObjectStore(String bucket, String endpoint, String region, boolean pathStyle,
                         String accessKey, String secretKey) {
        this.bucket = bucket;
        AwsCredentialsProvider creds = (accessKey != null && !accessKey.isEmpty())
            ? StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey))
            : DefaultCredentialsProvider.create();   // env AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY, etc.
        S3ClientBuilder b = S3Client.builder()
            .region(Region.of(region))
            .credentialsProvider(creds)
            .forcePathStyle(pathStyle);
        if (endpoint != null && !endpoint.isEmpty()) {
            b.endpointOverride(URI.create(endpoint));
        }
        this.s3 = b.build();
    }

    @Override
    public List<String> listKeys(String prefix, String startAfter, int max) throws IOException {
        try {
            ListObjectsV2Request.Builder req = ListObjectsV2Request.builder()
                .bucket(bucket).prefix(prefix).maxKeys(max);
            if (startAfter != null) {
                req.startAfter(startAfter);
            }
            ListObjectsV2Response resp = s3.listObjectsV2(req.build());
            List<String> keys = new ArrayList<>();
            for (S3Object o : resp.contents()) {
                keys.add(o.key());
            }
            return keys;
        } catch (SdkException e) {
            throw new IOException("list s3://" + bucket + "/" + prefix + " failed: " + e.getMessage(), e);
        }
    }

    @Override
    public List<String> listFolders(String prefix) throws IOException {
        try {
            List<String> out = new ArrayList<>();
            String token = null;
            do {
                ListObjectsV2Request.Builder req = ListObjectsV2Request.builder()
                    .bucket(bucket).prefix(prefix).delimiter("/");
                if (token != null) {
                    req.continuationToken(token);
                }
                ListObjectsV2Response resp = s3.listObjectsV2(req.build());
                for (CommonPrefix p : resp.commonPrefixes()) {
                    out.add(p.prefix());
                }
                token = Boolean.TRUE.equals(resp.isTruncated()) ? resp.nextContinuationToken() : null;
            } while (token != null);
            return out;
        } catch (SdkException e) {
            throw new IOException("list folders s3://" + bucket + "/" + prefix + " failed: " + e.getMessage(), e);
        }
    }

    @Override
    public byte[] get(String key) throws IOException {
        try (ResponseInputStream<GetObjectResponse> in =
                 s3.getObject(GetObjectRequest.builder().bucket(bucket).key(key).build())) {
            return in.readAllBytes();
        } catch (SdkException e) {
            throw new IOException("get s3://" + bucket + "/" + key + " failed: " + e.getMessage(), e);
        }
    }

    @Override
    public boolean exists(String key) throws IOException {
        try {
            s3.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build());
            return true;
        } catch (NoSuchKeyException e) {
            return false;
        } catch (S3Exception e) {
            if (e.statusCode() == 404) {
                return false;
            }
            throw new IOException("head s3://" + bucket + "/" + key + " failed: " + e.getMessage(), e);
        } catch (SdkException e) {
            throw new IOException("head s3://" + bucket + "/" + key + " failed: " + e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        s3.close();
    }
}

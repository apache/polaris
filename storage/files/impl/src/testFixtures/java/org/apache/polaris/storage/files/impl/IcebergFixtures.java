/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.storage.files.impl;

import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.IcebergBridge;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.types.Types;

public class IcebergFixtures {
  public final Schema schema;
  public final PartitionSpec spec;
  public final TableMetadata tableMetadata;
  public final String tableMetadataString;
  public final byte[] tableMetadataBytes;

  public final String prefix;
  public final int numSnapshots;
  public final int numManifestFiles;
  public final int numDataFiles;
  public final boolean appendHistory;
  public final int numExpiredSnapshots;
  public final boolean deletionVectors;
  public final int formatVersion;

  public IcebergFixtures(String prefix, int numSnapshots, int numManifestFiles, int numDataFiles) {
    this(prefix, numSnapshots, numManifestFiles, numDataFiles, false, 0, false);
  }

  /**
   * Creates the fixtures.
   *
   * @param appendHistory if {@code false}, the manifest list of a snapshot only references the
   *     manifest files added by that snapshot, if {@code true}, it also references the manifest
   *     files of all previous snapshots, like append-only commits without manifest merging
   * @param numExpiredSnapshots the number of oldest snapshots that are not in the table metadata,
   *     like expired snapshots, their manifest lists do not exist, but their manifest files are
   *     still referenced by the manifest lists of later snapshots if {@code appendHistory} is set
   * @param deletionVectors if {@code true}, creates a format version 3 table, each snapshot also
   *     adds a delete manifest file with a deletion vector for each of its data files, all deletion
   *     vectors of a snapshot are stored in the same Puffin file
   */
  public IcebergFixtures(
      String prefix,
      int numSnapshots,
      int numManifestFiles,
      int numDataFiles,
      boolean appendHistory,
      int numExpiredSnapshots,
      boolean deletionVectors) {
    this.prefix = prefix;
    this.numSnapshots = numSnapshots;
    this.numManifestFiles = numManifestFiles;
    this.numDataFiles = numDataFiles;
    this.appendHistory = appendHistory;
    this.numExpiredSnapshots = numExpiredSnapshots;
    this.deletionVectors = deletionVectors;
    this.formatVersion = deletionVectors ? 3 : 2;

    schema = new Schema(1, Types.NestedField.required(1, "foo", Types.StringType.get()));
    spec = PartitionSpec.unpartitioned();

    var tableMetadataBuilder =
        TableMetadata.buildFrom(
            TableMetadata.newTableMetadata(
                    schema,
                    spec,
                    prefix,
                    Map.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)))
                .withUUID());
    var addedRows = (long) numManifestFiles * numDataFiles;
    for (var snapshotId = numExpiredSnapshots + 1; snapshotId <= numSnapshots; snapshotId++) {
      var manifestList = manifestListPath(snapshotId);
      var snapshot =
          IcebergBridge.mockSnapshot(
              snapshotId,
              snapshotId,
              snapshotId > 1 ? (long) snapshotId - 1 : null,
              System.currentTimeMillis(),
              "APPEND",
              Map.of(),
              schema.schemaId(),
              manifestList,
              formatVersion >= 3 ? (snapshotId - 1) * addedRows : null,
              addedRows);
      tableMetadataBuilder.addSnapshot(snapshot);
    }
    tableMetadata = tableMetadataBuilder.build();

    tableMetadataString = TableMetadataParser.toJson(tableMetadata);
    tableMetadataBytes = tableMetadataString.getBytes(UTF_8);
  }

  public String manifestListPath(int snapshotId) {
    return format("%s%05d/snap-%d.avro", prefix, snapshotId, snapshotId);
  }

  public byte[] serializedManifestList(long snapshotId) {
    var output = new ByteArrayOutputStream();
    OutputFile outputFile = new InMemoryOutputFile(output);

    try (FileAppender<ManifestFile> manifestListWriter =
        Avro.write(outputFile)
            .schema(ManifestFile.schema())
            .named("manifest_file")
            .overwrite()
            .build()) {
      // New manifest files first, then the ones of previous snapshots, like Iceberg's appends
      for (var addedSnapshotId = snapshotId;
          addedSnapshotId >= (appendHistory ? 1 : snapshotId);
          addedSnapshotId--) {
        for (int i = 0; i < numManifestFiles; i++) {
          var manifestPath = manifestFilePath(addedSnapshotId, i);

          // Create a manifest file and get its ManifestFile metadata
          var tempManifestOutput = new ByteArrayOutputStream();
          OutputFile tempManifestOutputFile =
              new InMemoryOutputFile(tempManifestOutput, manifestPath);
          ManifestWriter<DataFile> tempWriter =
              org.apache.iceberg.ManifestFiles.write(
                  formatVersion, spec, tempManifestOutputFile, addedSnapshotId);
          for (int j = 0; j < numDataFiles; j++) {
            var dataFilePath = dataFilePath(addedSnapshotId, i, j);
            DataFile dataFile =
                DataFiles.builder(spec)
                    .withFormat(FileFormat.PARQUET)
                    .withPath(dataFilePath)
                    .withFileSizeInBytes(1024)
                    .withRecordCount(1)
                    .build();
            tempWriter.add(dataFile);
          }
          tempWriter.close();
          ManifestFile manifestFile = tempWriter.toManifestFile();

          manifestListWriter.add(manifestFile);
        }
        if (deletionVectors) {
          var deleteManifestPath = deleteManifestFilePath(addedSnapshotId);
          manifestListWriter.add(
              writeDeleteManifest(
                  addedSnapshotId,
                  new InMemoryOutputFile(new ByteArrayOutputStream(), deleteManifestPath)));
        }
      }
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return output.toByteArray();
  }

  public String manifestFilePath(long snapshotId, int file) {
    return format("%s%05d/%05d/xyz-m-manifest.avro", prefix, snapshotId, file);
  }

  public String deleteManifestFilePath(long snapshotId) {
    return format("%s%05d/xyz-m-deletes.avro", prefix, snapshotId);
  }

  /** The Puffin file containing the deletion vectors of all data files of a snapshot. */
  public String deletionVectorsPath(long snapshotId) {
    return format("%s%05d/dvs.puffin", prefix, snapshotId);
  }

  public byte[] serializedDeleteManifestFile(long snapshotId, String path) {
    var output = new ByteArrayOutputStream();
    writeDeleteManifest(snapshotId, new InMemoryOutputFile(output, path));
    return output.toByteArray();
  }

  private ManifestFile writeDeleteManifest(long snapshotId, OutputFile outputFile) {
    var dvsPath = deletionVectorsPath(snapshotId);
    var writer =
        org.apache.iceberg.ManifestFiles.writeDeleteManifest(
            formatVersion, spec, outputFile, snapshotId);
    try (writer) {
      var offset = 4L;
      for (int manifest = 0; manifest < numManifestFiles; manifest++) {
        for (int file = 0; file < numDataFiles; file++) {
          writer.add(
              FileMetadata.deleteFileBuilder(spec)
                  .ofPositionDeletes()
                  .withFormat(FileFormat.PUFFIN)
                  .withPath(dvsPath)
                  .withFileSizeInBytes(1024)
                  .withRecordCount(1)
                  .withReferencedDataFile(dataFilePath(snapshotId, manifest, file))
                  .withContentOffset(offset)
                  .withContentSizeInBytes(40)
                  .build());
          offset += 40;
        }
      }
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return writer.toManifestFile();
  }

  public String dataFilePath(long snapshotId, int manifest, int file) {
    return format("%s%05d/%05d/%05d/data.parquet", prefix, snapshotId, manifest, file);
  }

  public byte[] serializedManifestFile(long snapshotId, int manifest, String path) {
    var output = new ByteArrayOutputStream();
    OutputFile outputFile = new InMemoryOutputFile(output, path);

    try (ManifestWriter<DataFile> manifestFileWriter =
        org.apache.iceberg.ManifestFiles.write(formatVersion, spec, outputFile, snapshotId)) {
      for (int i = 0; i < numDataFiles; i++) {
        var dataFilePath = dataFilePath(snapshotId, manifest, i);
        DataFile dataFile =
            DataFiles.builder(spec)
                .withFormat(FileFormat.PARQUET)
                .withPath(dataFilePath)
                .withFileSizeInBytes(1024)
                .withRecordCount(1)
                .build();
        manifestFileWriter.add(dataFile);
      }
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return output.toByteArray();
  }

  private record InMemoryOutputFile(ByteArrayOutputStream output, String path)
      implements OutputFile {
    InMemoryOutputFile(ByteArrayOutputStream output) {
      this(output, "in-memory");
    }

    @Override
    public PositionOutputStream create() {
      return new ByteArrayPositionOutputStream(output);
    }

    @Override
    public PositionOutputStream createOrOverwrite() {
      output.reset();
      return new ByteArrayPositionOutputStream(output);
    }

    @Override
    public String location() {
      return path;
    }

    @Override
    public InputFile toInputFile() {
      throw new UnsupportedOperationException("Not implemented");
    }
  }

  private static class ByteArrayPositionOutputStream
      extends org.apache.iceberg.io.PositionOutputStream {
    private final ByteArrayOutputStream output;

    ByteArrayPositionOutputStream(ByteArrayOutputStream output) {
      this.output = output;
    }

    @Override
    public long getPos() {
      return output.size();
    }

    @Override
    public void write(int b) throws IOException {
      output.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      output.write(b, off, len);
    }

    @Override
    public void close() throws IOException {
      output.close();
    }
  }
}

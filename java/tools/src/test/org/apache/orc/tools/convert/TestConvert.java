/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.orc.tools.convert;

import org.apache.commons.cli.ParseException;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.RecordReader;
import org.apache.orc.TestConf;
import org.apache.orc.TypeDescription;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.TimeZone;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestConvert implements TestConf {

  public static final TimeZone DEFAULT_TIME_ZONE = TimeZone.getDefault();

  Path workDir = new Path(System.getProperty("test.tmp.dir"));
  FileSystem fs;
  Path testFilePath;

  @BeforeEach
  public void openFileSystem () throws Exception {
    fs = FileSystem.getLocal(conf);
    testFilePath = new Path(workDir + File.separator + "TestConvert.testConvert.orc");
    fs.delete(testFilePath, false);
  }

  @BeforeAll
  public static void changeDefaultTimeZone() {
    TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
  }

  @AfterAll
  public static void resetDefaultTimeZone() {
    TimeZone.setDefault(DEFAULT_TIME_ZONE);
  }

  @ParameterizedTest
  @ValueSource(strings = {"jsonl", "ndjson", "jsonl.gz", "ndjson.gz"})
  public void testConvertJsonLines(String extension) throws IOException, ParseException {
    Path input = new Path(workDir, "test-convert-json-lines." + extension);
    try (FSDataOutputStream file = fs.create(input, true);
         OutputStream output = extension.endsWith(".gz") ? new GZIPOutputStream(file) : file) {
      output.write("{\"id\":1}\n{\"id\":2}\n".getBytes(StandardCharsets.UTF_8));
    }

    ConvertTool.main(conf, new String[]{"--schema", "struct<id:int>", "-o",
        testFilePath.toString(), input.toString()});

    try (Reader reader = OrcFile.createReader(testFilePath, OrcFile.readerOptions(conf))) {
      assertEquals(2, reader.getNumberOfRows());
    }
  }

  @Test
  public void testConvertCustomTimestampFromCsv() throws IOException, ParseException {
    Path csvFile = new Path(workDir + File.separator + "test.csv");
    FSDataOutputStream stream = fs.create(csvFile, true);
    String[] timeValues = new String[] {"0001-01-01 00:00:00.000", "2021-12-01 18:36:00.800"};
    stream.writeBytes(String.join("\n", timeValues));
    stream.close();
    String schema = "struct<d:timestamp>";
    String timestampFormat = "yyyy-MM-dd HH:mm:ss.SSS";
    TypeDescription readSchema = TypeDescription.fromString(schema);

    ConvertTool.main(conf, new String[]{"--schema", schema, "-o", testFilePath.toString(),
        "-t", timestampFormat, csvFile.toString()});

    assertTrue(fs.exists(testFilePath));

    Reader reader = OrcFile.createReader(testFilePath, OrcFile.readerOptions(conf));
    VectorizedRowBatch batch = readSchema.createRowBatch();
    RecordReader rowIterator = reader.rows(reader.options().schema(readSchema));
    TimestampColumnVector tcv = (TimestampColumnVector) batch.cols[0];

    while (rowIterator.nextBatch(batch)) {
      for (int row = 0; row < batch.size; ++row) {
        Timestamp timestamp = Timestamp.valueOf(timeValues[row]);
        assertEquals(timestamp.getTime(), tcv.time[row]);
        assertEquals(timestamp.getNanos(), tcv.nanos[row]);
      }
    }
    rowIterator.close();
  }

}

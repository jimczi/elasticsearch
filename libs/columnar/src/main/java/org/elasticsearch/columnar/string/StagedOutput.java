/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.IOUtils;

import java.io.Closeable;
import java.io.IOException;

/** Bytes held on heap up to a limit and in a temporary file past it. {@link #close} deletes the file. */
final class StagedOutput extends DataOutput implements Closeable {

    static final long HEAP_LIMIT = 1 << 20;

    private final Directory directory;
    private final IOContext context;
    private final String prefix;
    private final String suffix;
    private final long heapLimit;
    private final ByteBuffersDataOutput heap = new ByteBuffersDataOutput();
    private IndexOutput file;
    private boolean fileOpen;
    private DataOutput out = heap;

    StagedOutput(Directory directory, IOContext context, String prefix, String suffix, long heapLimit) {
        this.directory = directory;
        this.context = context;
        this.prefix = prefix;
        this.suffix = suffix;
        this.heapLimit = heapLimit;
    }

    @Override
    public void writeByte(byte b) throws IOException {
        out.writeByte(b);
        spillIfFull();
    }

    @Override
    public void writeBytes(byte[] b, int offset, int length) throws IOException {
        out.writeBytes(b, offset, length);
        spillIfFull();
    }

    @Override
    public void writeInt(int i) throws IOException {
        out.writeInt(i);
        spillIfFull();
    }

    @Override
    public void writeLong(long i) throws IOException {
        out.writeLong(i);
        spillIfFull();
    }

    private void spillIfFull() throws IOException {
        if (file == null && heap.size() > heapLimit) {
            file = directory.createTempOutput(prefix, suffix, context);
            fileOpen = true;
            heap.copyTo(file);
            heap.reset();
            out = file;
        }
    }

    long size() {
        return file == null ? heap.size() : file.getFilePointer();
    }

    /** Appends every byte written to {@code target}. Nothing can be written after. */
    void copyTo(IndexOutput target) throws IOException {
        if (file == null) {
            heap.copyTo(target);
            return;
        }
        final String name = file.getName();
        out = null;
        closeFile();
        try (IndexInput in = directory.openInput(name, IOContext.READONCE)) {
            target.copyBytes(in, in.length());
        }
    }

    private void closeFile() throws IOException {
        if (fileOpen) {
            fileOpen = false;
            file.close();
        }
    }

    @Override
    public void close() throws IOException {
        if (file != null) {
            try {
                closeFile();
            } finally {
                IOUtils.deleteFilesIgnoringExceptions(directory, file.getName());
                file = null;
            }
        }
    }
}

package com.project.mq.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;

/**
 * Symlink-refusing file helpers shared by the storage components. Queue data and
 * metadata are plain files created and renamed inside the queue directory; a symbolic
 * link planted at one of those names must never redirect a read, append, truncate or
 * temporary-file write outside the directory.
 */
final class StorageFiles {

    private StorageFiles() {
    }

    static byte[] readAllBytes(Path file) throws IOException {
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
                throw new java.nio.file.NoSuchFileException(file.toString());
            }
            throw new IOException("refusing to follow non-regular storage file " + file);
        }
        // Open and read through the same NOFOLLOW handle so the path cannot be swapped for
        // a symbolic link between the regular-file check and the read.
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ,
                LinkOption.NOFOLLOW_LINKS)) {
            long size = channel.size();
            if (size > Integer.MAX_VALUE) {
                throw new IOException("storage file is too large to read: " + file);
            }
            ByteBuffer buffer = ByteBuffer.allocate((int) size);
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer);
                if (read < 0) {
                    throw new IOException("storage file shrank while being read: " + file);
                }
            }
            return buffer.array();
        }
    }

    static FileChannel open(Path file, OpenOption... options) throws IOException {
        OpenOption[] guarded = Arrays.copyOf(options, options.length + 1);
        guarded[options.length] = LinkOption.NOFOLLOW_LINKS;
        return FileChannel.open(file, guarded);
    }
}

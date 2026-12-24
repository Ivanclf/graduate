package com.project.mq.storage;

import java.io.IOException;

/** Test seam for deterministic checkpoint interruption; production installs {@link #NONE}. */
@FunctionalInterface
interface CheckpointObserver {

    CheckpointObserver NONE = stage -> {
    };

    void at(CheckpointStage stage) throws IOException;
}

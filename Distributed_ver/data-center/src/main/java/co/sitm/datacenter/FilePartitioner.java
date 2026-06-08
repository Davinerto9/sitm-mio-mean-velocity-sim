package co.sitm.datacenter;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

public class FilePartitioner {
    public static class Partition {
        public long startOffset;
        public long endOffset;
    }

    public static Partition[] partitionFile(File f, int parts) {
        long length = f.length();
        long partSize = length / parts;
        List<Partition> list = new ArrayList<>();
        long offset = 0;
        for (int i = 0; i < parts; i++) {
            Partition p = new Partition();
            p.startOffset = offset;
            p.endOffset = (i == parts - 1) ? length : offset + partSize - 1;
            list.add(p);
            offset += partSize;
        }
        return list.toArray(new Partition[0]);
    }
}

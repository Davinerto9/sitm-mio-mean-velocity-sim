package co.sitm.presplit;

import co.sitm.util.FastCsvParser;
import java.io.*;
import java.util.*;

public class PresplitMain {

    private static final int BUFFER_SIZE = 1024 * 1024; // 1MB read buffer

    public static void main(String[] args) {
        if (args.length < 3) {
            System.err.println("Usage: PresplitMain <inputFile> <numWorkers> <outputDir>");
            System.exit(1);
        }

        String inputFile = args[0];
        int numWorkers = Integer.parseInt(args[1]);
        String outputDir = args[2];

        File dir = new File(outputDir);
        if (!dir.exists()) dir.mkdirs();

        System.out.println("==============================================");
        System.out.println(" SITM-MIO -- PHASE 0: Presplit (Bus Affinity)");
        System.out.println("==============================================");
        System.out.printf("Input: %s%nWorkers: %d%nOutput: %s%n", inputFile, numWorkers, outputDir);

        long t0 = System.currentTimeMillis();
        long linesRead = 0;
        long bytesReadTotal = 0;

        try {
            // Abrir N streams de salida
            FileOutputStream[] outputs = new FileOutputStream[numWorkers];
            for (int i = 0; i < numWorkers; i++) {
                outputs[i] = new FileOutputStream(new File(dir, String.format("chunk_%02d.csv", i)));
            }

            try (FileInputStream fis = new FileInputStream(inputFile)) {
                byte[] buffer = new byte[BUFFER_SIZE];
                byte[] lineBuffer = new byte[8192];
                int linePos = 0;
                int bytesRead;

                while ((bytesRead = fis.read(buffer)) != -1) {
                    bytesReadTotal += bytesRead;
                    for (int i = 0; i < bytesRead; i++) {
                        byte b = buffer[i];
                        if (b == '\n' || b == '\r') {
                            if (linePos > 0) {
                                processAndRouteLine(lineBuffer, linePos, outputs, numWorkers);
                                linesRead++;
                                linePos = 0;

                                if (linesRead % 5000000 == 0) {
                                    printProgress(linesRead, bytesReadTotal, t0);
                                }
                            }
                        } else if (linePos < lineBuffer.length) {
                            lineBuffer[linePos++] = b;
                        }
                    }
                }
            }

            // Cerrar todos los outputs
            for (FileOutputStream fos : outputs) {
                fos.flush();
                fos.close();
            }

            long t1 = System.currentTimeMillis();
            System.out.println("----------------------------------------------");
            System.out.printf("COMPLETED: %,d lines processed in %,d ms%n", linesRead, (t1 - t0));
            System.out.printf("Avg Speed: %.2f MB/s%n", (bytesReadTotal / 1024.0 / 1024.0) / ((t1 - t0) / 1000.0));

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void processAndRouteLine(byte[] b, int len, FileOutputStream[] outputs, int k) throws IOException {
        int lastComma = -1;
        // El busId está en la última columna del CSV
        for (int i = len - 1; i >= 0; i--) {
            if (b[i] == ',') {
                lastComma = i;
                break;
            }
        }

        if (lastComma != -1) {
            int busId = FastCsvParser.parseFastInt(b, lastComma + 1, len);
            int slot = Math.abs(busId % k);
            outputs[slot].write(b, 0, len);
            outputs[slot].write('\n');
        }
    }

    private static void printProgress(long lines, long bytes, long t0) {
        long elapsed = System.currentTimeMillis() - t0;
        double speed = (bytes / 1024.0 / 1024.0) / (elapsed / 1000.0);
        System.out.printf("[PREsplit] %,15d lines — %,10d ms — Speed: %.2f MB/s%n", lines, elapsed, speed);
    }
}

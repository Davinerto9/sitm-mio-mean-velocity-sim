package co.sitm.spd;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.*;

public class SPDProcessor {
    public static void main(String[] args) throws Exception {
        System.out.println("SPDProcessor stub — utiliza WorkerTask para procesar particiones localmente");

        ArrayBlockingQueue<List<String>> q = new ArrayBlockingQueue<>(4);
        Set<Integer> active = null; // procesa todas las rutas por defecto

        // Ejemplo mínimo: no hay entradas reales aquí, es solo esquema
        WorkerTask worker = new WorkerTask(1, q, active);
        System.out.println("Instanciado WorkerTask: " + worker);
    }
}

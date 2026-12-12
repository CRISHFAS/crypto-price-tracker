package com.crishfas.crypto_price_tracker.feed;

import java.net.ConnectException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/** Texto legible para un fallo de conexión: sin envoltorios y sin silencios. */
final class ConnectionErrors {

    private ConnectionErrors() {
    }

    static String describe(Throwable error) {
        if (error == null) {
            return "error desconocido";
        }
        Throwable root = error;
        while ((root instanceof CompletionException || root instanceof ExecutionException)
                && root.getCause() != null) {
            root = root.getCause();
        }
        String name = root.getClass().getSimpleName();
        String message = root.getMessage();
        if (message != null && !message.isBlank()) {
            return name + ": " + message;
        }
        if (root instanceof ConnectException) {
            return name + " (sin mensaje del sistema; conexión rechazada o red inalcanzable)";
        }
        return name + " (sin mensaje)";
    }
}

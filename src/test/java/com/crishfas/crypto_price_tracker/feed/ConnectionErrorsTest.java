package com.crishfas.crypto_price_tracker.feed;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.ConnectException;
import java.net.http.HttpConnectTimeoutException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;

class ConnectionErrorsTest {

    private static final String PISTA =
            "ConnectException (sin mensaje del sistema; conexión rechazada o red inalcanzable)";

    @Test
    void unErrorNuloSeDescribeSinFallar() {
        assertThat(ConnectionErrors.describe(null)).isEqualTo("error desconocido");
    }

    @Test
    void elRechazoDeConexionSinMensajeLlevaUnaPista() {
        Throwable error = new CompletionException(new ConnectException());
        assertThat(ConnectionErrors.describe(error)).isEqualTo(PISTA);
    }

    @Test
    void elTiempoAgotadoConservaSuMensaje() {
        Throwable error = new CompletionException(new HttpConnectTimeoutException("HTTP connect timed out"));
        assertThat(ConnectionErrors.describe(error))
                .isEqualTo("HttpConnectTimeoutException: HTTP connect timed out");
    }

    @Test
    void unaConnectExceptionConMensajeNoLlevaLaPista() {
        assertThat(ConnectionErrors.describe(new ConnectException("Connection refused")))
                .isEqualTo("ConnectException: Connection refused");
    }

    @Test
    void losEnvoltoriosAnidadosSeQuitan() {
        Throwable error = new CompletionException(new ExecutionException(new ConnectException()));
        assertThat(ConnectionErrors.describe(error)).isEqualTo(PISTA);
    }

    @Test
    void unEnvoltorioSinCausaSeDescribeASiMismo() {
        assertThat(ConnectionErrors.describe(new CompletionException("fallo", null)))
                .isEqualTo("CompletionException: fallo");
    }

    @Test
    void otraExcepcionSinMensajeLoDice() {
        assertThat(ConnectionErrors.describe(new IllegalStateException()))
                .isEqualTo("IllegalStateException (sin mensaje)");
    }

    @Test
    void unMensajeEnBlancoCuentaComoAusente() {
        assertThat(ConnectionErrors.describe(new RuntimeException("   ")))
                .isEqualTo("RuntimeException (sin mensaje)");
    }
}

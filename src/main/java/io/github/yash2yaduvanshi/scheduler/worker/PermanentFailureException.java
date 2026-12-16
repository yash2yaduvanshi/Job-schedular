package io.github.yash2yaduvanshi.scheduler.worker;

/** Thrown by a handler when trying again cannot help, for example because the input is wrong. */
public class PermanentFailureException extends Exception {

    public PermanentFailureException(String message) {
        super(message);
    }
}

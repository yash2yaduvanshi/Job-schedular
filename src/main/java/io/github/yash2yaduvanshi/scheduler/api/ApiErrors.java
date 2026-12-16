package io.github.yash2yaduvanshi.scheduler.api;

import io.github.yash2yaduvanshi.scheduler.job.JobService.InvalidJobException;
import io.github.yash2yaduvanshi.scheduler.job.JobService.JobConflictException;
import io.github.yash2yaduvanshi.scheduler.job.JobService.JobNotFoundException;
import java.util.stream.Collectors;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.HandlerMethodValidationException;

/** Turns exceptions into HTTP answers. Spring handles other malformed requests itself. */
@Order(Ordered.HIGHEST_PRECEDENCE)
@RestControllerAdvice
class ApiErrors {

    /** Says what is wrong, where Spring's own answer is only "Validation failure". */
    @ExceptionHandler
    ProblemDetail invalidInput(HandlerMethodValidationException e) {
        String detail = e.getParameterValidationResults().stream()
                .flatMap(parameter -> parameter.getResolvableErrors().stream().map(error ->
                        (error instanceof FieldError field ? field.getField()
                                : parameter.getMethodParameter().getParameterName())
                                + " " + error.getDefaultMessage()))
                .sorted().collect(Collectors.joining(", "));
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, detail);
    }

    @ExceptionHandler
    ProblemDetail invalid(InvalidJobException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail notFound(JobNotFoundException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler
    ProblemDetail conflict(JobConflictException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }
}

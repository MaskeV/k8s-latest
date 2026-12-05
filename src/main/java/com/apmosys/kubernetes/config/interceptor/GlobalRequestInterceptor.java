package com.apmosys.kubernetes.config.interceptor;


import com.apmosys.kubernetes.util.CustomException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import java.io.IOException;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.LocalDateTime;

@Component
public class GlobalRequestInterceptor implements HandlerInterceptor {

    private static final Logger logger= LoggerFactory.getLogger(GlobalRequestInterceptor.class);
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws IOException {
        SimpleDateFormat sf=new SimpleDateFormat("yyyyMMddHHmm");
        String st = request.getParameter("st");
        String et = request.getParameter("et");
        String entityId=request.getParameter("entityId");
        if (st != null && et != null) {
            try {
                double startTimeBucket=Double.parseDouble(st);
                double endTimeBucket=Double.parseDouble(et);
                if(st.length()!=et.length() || st.length()!=12){
                    throw new CustomException(CustomException.INVALID_DATETIME_FORMAT);
                }
                if (startTimeBucket > endTimeBucket) {
                    throw new CustomException(CustomException.RANGE_CHECK_EXCEPTION);
                }
                sf.parse(st);sf.parse(et);
            } catch (NumberFormatException | ParseException e) {
                throw new CustomException(CustomException.INVALID_DATETIME_FORMAT);
            }
        }
        request.setAttribute("start_time", System.currentTimeMillis());
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        long startTime = (Long) request.getAttribute("start_time");
        long duration = System.currentTimeMillis() - startTime;
        logger.info("Request [{} {}] completed in {} ms", request.getMethod(), request.getRequestURI(), duration);
    }
}

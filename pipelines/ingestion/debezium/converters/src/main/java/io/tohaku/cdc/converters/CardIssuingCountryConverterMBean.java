package io.tohaku.cdc.converters;

/** JMX view of the converter counter (object name io.tohaku.cdc:type=CardIssuingCountryConverter). */
public interface CardIssuingCountryConverterMBean {
    /** Values that were not valid JSON or whose country code was not two letters; emitted as NULL. */
    long getMalformedCount();
}

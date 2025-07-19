package com.first.mini.bobr.streaming.framework.core;

import java.util.Iterator;

public interface StreamSource<T> {

    Iterator<T> getStream();
}

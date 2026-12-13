/*
 * Copyright (C) 2020 Square, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package retrofit2.adapter.rxjava3;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Observer;
import io.reactivex.rxjava3.disposables.Disposable;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import okhttp3.Call;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.mockwebserver.MockWebServer;
import okio.Timeout;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import retrofit2.Callback;
import retrofit2.Response;
import retrofit2.Retrofit;
import retrofit2.http.GET;

public final class CancelDisposeTest {
  @Rule public final MockWebServer server = new MockWebServer();

  interface Service {
    @GET("/")
    Observable<String> go();
  }

  private final OkHttpClient client = new OkHttpClient();
  private Service service;

  @Before
  public void setUp() {
    Retrofit retrofit =
        new Retrofit.Builder()
            .baseUrl(server.url("/"))
            .addConverterFactory(new StringConverterFactory())
            .addCallAdapterFactory(RxJava3CallAdapterFactory.create())
            .callFactory(client)
            .build();
    service = retrofit.create(Service.class);
  }

  @Test
  public void disposeCancelsCall() {
    Disposable disposable = service.go().subscribe();
    List<Call> calls = client.dispatcher().runningCalls();
    assertEquals(1, calls.size());
    disposable.dispose();
    assertTrue(calls.get(0).isCanceled());
  }

  @SuppressWarnings("ResultOfMethodCallIgnored")
  @Test
  public void disposeBeforeEnqueueDoesNotEnqueue() {
    service.go().test(true);
    List<Call> calls = client.dispatcher().runningCalls();
    assertEquals(0, calls.size());
  }

  @Test
  public void cancelDoesNotDispose() {
    Disposable disposable = service.go().subscribe();
    List<Call> calls = client.dispatcher().runningCalls();
    assertEquals(1, calls.size());
    calls.get(0).cancel();
    assertFalse(disposable.isDisposed());
  }

  @Test
  public void disposeBeforeCallCancelPreventsOnError() throws InterruptedException {
    CountDownLatch enqueued = new CountDownLatch(1);
    CountDownLatch cancelEntered = new CountDownLatch(1);
    CountDownLatch failureDelivered = new CountDownLatch(1);
    AtomicReference<Callback<String>> callbackRef = new AtomicReference<>();

    retrofit2.Call<String> call =
        new retrofit2.Call<String>() {
          private volatile boolean canceled;

          @Override
          public Response<String> execute() {
            throw new UnsupportedOperationException();
          }

          @Override
          public void enqueue(Callback<String> callback) {
            callbackRef.set(callback);
            enqueued.countDown();
          }

          @Override
          public boolean isExecuted() {
            return true;
          }

          @Override
          public void cancel() {
            cancelEntered.countDown();
            try {
              failureDelivered.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              throw new AssertionError(e);
            }
            canceled = true;
          }

          @Override
          public boolean isCanceled() {
            return canceled;
          }

          @Override
          public retrofit2.Call<String> clone() {
            return this;
          }

          @Override
          public Request request() {
            return new Request.Builder().url("http://localhost/").build();
          }

          @Override
          public Timeout timeout() {
            return Timeout.NONE;
          }
        };

    AtomicBoolean onErrorCalled = new AtomicBoolean();
    AtomicReference<Disposable> disposableRef = new AtomicReference<>();
    new CallEnqueueObservable<>(call)
        .subscribe(
            new Observer<Response<String>>() {
              @Override
              public void onSubscribe(Disposable d) {
                disposableRef.set(d);
              }

              @Override
              public void onNext(Response<String> response) {}

              @Override
              public void onError(Throwable e) {
                onErrorCalled.set(true);
              }

              @Override
              public void onComplete() {}
            });

    assertTrue(enqueued.await(5, TimeUnit.SECONDS));
    Thread failThread =
        new Thread(() -> {
          try {
            assertTrue(cancelEntered.await(5, TimeUnit.SECONDS));
            callbackRef.get().onFailure(call, new IOException("boom"));
          } catch (InterruptedException e) {
            throw new AssertionError(e);
          } finally {
            failureDelivered.countDown();
          }
        });
    failThread.start();

    disposableRef.get().dispose();
    failThread.join(5_000);

    assertFalse(onErrorCalled.get());
  }
}

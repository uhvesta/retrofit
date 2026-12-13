/*
 * Copyright (C) 2026 Square, Inc.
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
package retrofit2.mock;

import static com.google.common.truth.Truth.assertThat;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Test;
import retrofit2.Call;
import retrofit2.Callback;
import retrofit2.Response;

public final class BehaviorCallTest {
  private final ExecutorService executor = Executors.newCachedThreadPool();

  @After
  public void tearDown() {
    executor.shutdownNow();
  }

  @Test
  public void executeAndCancelConcurrentlyDoesNotHang() throws InterruptedException {
    NetworkBehavior behavior = NetworkBehavior.create();
    behavior.setDelay(10, SECONDS);
    behavior.setVariancePercent(0);
    behavior.setFailurePercent(0);
    behavior.setErrorPercent(0);

    BehaviorCall<String> call = new BehaviorCall<>(behavior, executor, Calls.response("ok"));

    AtomicReference<Throwable> errorRef = new AtomicReference<>();
    AtomicReference<Response<String>> responseRef = new AtomicReference<>();
    Thread executeThread =
        new Thread(() -> {
          try {
            responseRef.set(call.execute());
          } catch (Throwable t) {
            errorRef.set(t);
          }
        });
    executeThread.start();
    call.cancel();
    executeThread.join(5_000);

    assertThat(executeThread.isAlive()).isFalse();
    assertThat(responseRef.get()).isNull();
    Throwable error = errorRef.get();
    assertThat(error).isInstanceOf(IOException.class);
    assertThat(error).hasMessageThat().isEqualTo("canceled");
  }

  @Test
  public void enqueueAndCancelConcurrentlyAlwaysDeliversFailure() throws InterruptedException {
    NetworkBehavior behavior = NetworkBehavior.create();
    behavior.setDelay(10, SECONDS);
    behavior.setVariancePercent(0);
    behavior.setFailurePercent(0);
    behavior.setErrorPercent(0);

    BehaviorCall<String> call = new BehaviorCall<>(behavior, executor, Calls.response("ok"));

    CountDownLatch latch = new CountDownLatch(1);
    AtomicReference<Throwable> failureRef = new AtomicReference<>();
    AtomicBoolean gotResponse = new AtomicBoolean();
    call.enqueue(
        new Callback<String>() {
          @Override
          public void onResponse(Call<String> call, Response<String> response) {
            gotResponse.set(true);
            latch.countDown();
          }

          @Override
          public void onFailure(Call<String> call, Throwable t) {
            failureRef.set(t);
            latch.countDown();
          }
        });
    call.cancel();

    assertTrue(latch.await(5, SECONDS));
    assertThat(gotResponse.get()).isFalse();
    Throwable failure = failureRef.get();
    assertThat(failure).isInstanceOf(IOException.class);
    assertThat(failure).hasMessageThat().isEqualTo("canceled");
  }

  @Test
  public void cancelCancelsDelegateCall() {
    NetworkBehavior behavior = NetworkBehavior.create();
    behavior.setDelay(0, MILLISECONDS);
    behavior.setVariancePercent(0);
    behavior.setFailurePercent(0);
    behavior.setErrorPercent(0);

    Call<String> delegate = Calls.response("ok");
    BehaviorCall<String> call = new BehaviorCall<>(behavior, executor, delegate);
    call.cancel();
    assertThat(delegate.isCanceled()).isTrue();
  }
}

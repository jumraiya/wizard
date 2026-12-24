(ns wizard.circuit.core
  (:require
   [wizard.circuit.state :as c.state]
   [wizard.data-source :as d.src]
   #?(:clj [datomic.api :as d]))
  #?(:clj
     (:import
      (java.security MessageDigest)
      (java.util Arrays))))

(defprotocol Circuit
  (transact [this tx-data])
  (sync-data-source [this data-source])
  (initialize [this data-source])
  (get-last-processed-tx-id [this])
  (get-result [this])
  (get-result-range
    [this from]
    [this from to])
  (get-result-index-range
    [this start]
    [this start end])
  (get-result-count [this])
                                        ;  (with [this tx-data])
  (get-query [this])
  (record-circuit-fn [this query circuit-fn-body])
  (verify-circuit-fn [this circuit-fn-body]))

#?(:clj
   (do
     (defn- get-fn-body-sha [fn-body]
       (let [normalized-fn-body (-> fn-body read-string str)
             md (MessageDigest/getInstance "SHA-256")]
         (.digest md (.getBytes normalized-fn-body))))

     (defrecord CircuitImpl [circuit-fn circuit-state]
       Circuit
       (transact [_ tx-data]
         (circuit-fn circuit-state tx-data))
       (sync-data-source [this data-source]
         (loop [datoms (d.src/datoms-since-tx-id
                        data-source (c.state/get-last-processed-tx circuit-state))]
           (let [to-process (mapv
                             (fn [[e a v tx added?]]
                               [e (d/ident (d/db (-> data-source :ctx :conn)) a) v tx added?])
                             (take 1000 datoms))]
             (circuit-fn circuit-state to-process)
             (if-let [remaining (seq (drop 1000 datoms))]
               (recur remaining)
               this))))

       (initialize [this data-source]
         (loop [datoms (d.src/datoms data-source :eavt)]
           (let [to-process (mapv
                             (fn [[e a v tx added?]]
                               [e (d/ident (d/db (-> data-source :ctx :conn)) a) v tx added?])
                             (take 1000 datoms))]
             (circuit-fn circuit-state to-process)
             (if-let [remaining (seq (drop 1000 datoms))]
               (recur remaining)
               this))))

       (get-last-processed-tx-id [_]
         (c.state/get-last-processed-tx circuit-state))

       (get-result [_]
         (c.state/get-result circuit-state))

       (get-result-count [_]
         (c.state/get-result-count circuit-state))

       (get-result-range [_ from]
         (c.state/get-result-range circuit-state from from))

       (get-result-range [_ from to]
         (c.state/get-result-range circuit-state from to))

       (get-result-index-range [_ start]
         (c.state/get-result-index-range
          circuit-state start
          (c.state/get-result-count circuit-state)))

       (get-result-index-range [_ start end]
         (c.state/get-result-index-range
          circuit-state start (min end (c.state/get-result-count circuit-state))))

       (record-circuit-fn [_ query fn-body]
         (let [sha (get-fn-body-sha fn-body)]
           (c.state/store-fn-sha circuit-state sha)
           (c.state/set-query circuit-state query)))

       (get-query [_]
         (c.state/get-query circuit-state))

       (verify-circuit-fn [_ fn-body]
         ;; SHAs are byte arrays, which compare by identity under =
         (let [stored (c.state/get-fn-sha circuit-state)]
           (and (some? stored)
                (Arrays/equals ^bytes (get-fn-body-sha fn-body)
                               ^bytes stored)))))))


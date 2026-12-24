(ns wizard.data-source
  (:require
   #?(:clj [datalevin.core :as dl])
   [datascript.core :as ds]
   #?(:clj [datomic.api :as d])))


(defprotocol DataSource

  (transact [this tx-data])

  (datoms
    [this index]
    [this index c1]
    [this index c1 c2]
    [this index c1 c2 c3])

  (datoms-since-tx-id [this tx-id])
  (with [this db tx])
  (get-db [this]))

#?(:clj
   (do
     (defrecord DatalevinSource
                [ctx]

       DataSource

       (transact
         [_this tx-data]
         (dl/transact! (:conn ctx) tx-data))

       (datoms
         [_this index]
         (dl/datoms (dl/db (:conn ctx)) index))

       (datoms
         [_this index c1]
         (dl/datoms (dl/db (:conn ctx)) index c1))

       (datoms
         [_this index c1 c2]
         (dl/datoms (dl/db (:conn ctx)) index c1 c2))

       (datoms
         [_this index c1 c2 c3]
         (dl/datoms (dl/db (:conn ctx)) index c1 c2 c3))

       (datoms-since-tx-id
         [_ _tx-id]
         (throw (ex-info "datoms-since-tx-id not supported by Datalevin" {}))))

     (defrecord DatomicSource
                [ctx]

       DataSource

       (transact
         [_this tx-data]
         (let [{:keys [tx-data] :as res} @(d/transact (:conn ctx) tx-data)]
           (cond-> res
             (seq tx-data) (assoc :tx-id (:tx (first tx-data))))))

       (datoms
         [_this index]
         (d/datoms (d/db (:conn ctx)) index))

       (datoms
         [_this index c1]
         (d/datoms (d/db (:conn ctx)) index c1))

       (datoms
         [_this index c1 c2]
         (d/datoms (d/db (:conn ctx)) index c1 c2))

       (datoms
         [_this index c1 c2 c3]
         (d/datoms (d/db (:conn ctx)) index c1 c2 c3))

       (datoms-since-tx-id
         [_ tx-id]
         (let [t (or (and tx-id (d/tx->t tx-id))
                     (let [first-tx (ffirst (d/q '[:find (min ?tx)
                                                   :where [?tx :db/txInstant]]
                                                 (d/db (:conn ctx))))]
                       (d/tx->t first-tx)))]
           (mapcat :data (d/tx-range (d/log (:conn ctx)) (inc t) nil))))

       (with [_ db tx]
         (d/with db tx))

       (get-db [_]
         (d/db (:conn ctx))))

     (defn datalevin-source
       [db-conn]
       (->DatalevinSource {:conn db-conn}))

     (defn datomic-source
       [db-conn]
       (->DatomicSource {:conn db-conn}))))





(defrecord DataScriptSource
  [ctx]

  DataSource

  (transact
    [_this tx-data]
    (let [{:keys [tx-data] :as res} (ds/transact! (:conn ctx) tx-data)]
           (cond-> res
             (seq tx-data) (assoc :tx-id (:tx (first tx-data))))))


  (datoms
    [_this index]
    (ds/datoms @(:conn ctx) index))


  (datoms
    [_this index c1]
    (ds/datoms @(:conn ctx) index c1))


  (datoms
    [_this index c1 c2]
    (ds/datoms @(:conn ctx) index c1 c2))


  (datoms
    [_this index c1 c2 c3]
    (ds/datoms @(:conn ctx) index c1 c2 c3))

  (with [_ db tx]
    (ds/with db tx))

  (get-db [_]
    @(:conn ctx))

  (datoms-since-tx-id
    [_ _]
    #?(:clj (throw (ex-info "datoms-since-tx-id not supported by Datascript" {}))
       :cljs (throw (js/error "datoms-since-tx-id not supported by Datascript")))))


(defn datascript-source
  [db-conn]
  (->DataScriptSource {:conn db-conn}))


(defn datoms->vector [datoms]
  (into []
        (map (juxt :e :a :v))
        datoms))


(defn get-source-type
  [source]
  (cond
    #?@(:clj [(= "class wizard.data_source.DatomicSource" (str (type source))) :datomic])
    (instance? DataScriptSource source) :datascript
    #?@(:clj [(instance? DatalevinSource source) :datalevin])))

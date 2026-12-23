(ns wizard.zset
  (:require
   [caudex.dbsp :as dbsp]
   [org.replikativ.persistent-sorted-set :as sset]
   #?(:cljs [org.replikativ.persistent-sorted-set.btset :as btset])))


(defprotocol ZSet
  (slice [this prefix])
  (at [this k])
  (add-row [this zset-row])
  (add-zset [this zset]))

(defprotocol ZSetEntry
  (join-entry [this zset-row]))

(defn- compare-zset-entries [row-1 row-2]
  (let [indices (range (count (:tuple row-1)))
        tupl-1 (conj (:tuple row-1) (:wt row-1))
        tupl-2 (conj (:tuple row-2) (:wt row-2))]
    (loop [idx (first indices) indices (rest indices)]
      (let [val-1 (nth tupl-1 idx)
            val-2 (nth tupl-2 idx)
            r (if (or (identical? val-1 :*) (identical? val-2 :*))
                0
                (if (identical? (type val-1) (type val-2))
                  (compare val-1 val-2)
                ;; TODO enforce same types in zset entries?
                  (compare (str val-1) (str val-2)))
                #_(compare val-1 val-2))]
        (if (and (= r 0) (seq indices))
          (recur (first indices) (rest indices))
          r)))))


(defrecord ZSetVecEntry [tuple wt]
  #?@(:clj  [Comparable
             (compareTo [this row]
                        (compare-zset-entries this row))]
      :cljs [IComparable
             (-compare [this row]
                       (compare-zset-entries this row))]))

(defn mk-zset-entry [tuple wt]
  (->ZSetVecEntry tuple wt))

(extend-protocol ZSetEntry
  ZSetVecEntry
  (join-entry [this zset-row]
    (->ZSetVecEntry (into (:tuple this) (:tuple zset-row))
                    (and (:wt this) (:wt zset-row)))))

(extend-type nil
  ZSet
  (slice [_ _])
  (at [_ _])
  (add-row [_ _])
  (add-zset [_ zset] zset))

(extend-type #?(:clj  org.replikativ.persistent_sorted_set.PersistentSortedSet
                :cljs btset/BTSet)
  ZSet
  (slice [this lookup]
    (sset/slice this lookup lookup))
  (at [this k]
    (when-let [res (slice this k)]
      (if (> (count res) 1)
        (throw (ex-info "more than one row found for key!" {:key k}))
        (first res))))
  (add-row [this zset-row]
    (let [cur (at this (->ZSetVecEntry (:tuple zset-row) :*))]
      (if (and cur (not= (:wt zset-row) (:wt cur)))
        (disj this cur)
        (conj this zset-row))))
  (add-zset [this zset]
    (transduce
     (map identity)
     (fn add-zset-row
       ([zset row]
        (if-let [cur (sset/lookup zset (->ZSetVecEntry (:tuple row) (not (:wt row))))]
          (disj! zset cur)
          (conj! zset row)))
       ([zset]
        (persistent! zset)))
     (transient this)
     zset)
    #_(reduce
       add-row
       this
       zset)))



(defn mk-comparator [indices]
  (let [cmp (fn [row-1 row-2]
              (loop [idx (first indices) indices (rest indices)]
                (let [val-1 (nth (conj (:tuple row-1) (:wt row-1)) idx)
                      val-2 (nth (conj (:tuple row-2) (:wt row-2)) idx)
                      r (if (or (identical? val-1 :*) (identical? val-2 :*))
                          0
                          (if (identical? (type val-1) (type val-2))
                            (compare val-1 val-2)
                            ;; TODO enforce same types in zset entries?
                            (compare (str val-1) (str val-2)))
                          #_(compare val-1 val-2))]
                  (if (and (= r 0) (seq indices))
                    (recur (first indices) (rest indices))
                    r))))]
    cmp
    ;; #?(:clj (comparator cmp)
    ;;    :cljs cmp)
    ))

(defn mk-simple-comparator [indices]
  (fn [row-1 row-2]
    (loop [idx (first indices) indices (rest indices)]
      (let [val-1 (nth row-1 idx)
            val-2 (nth row-2 idx)
            r (if (or (identical? val-1 :*) (identical? val-2 :*))
                0
                (if (identical? (type val-1) (type val-2))
                  (compare val-1 val-2)
                            ;; TODO enforce same types in zset entries?
                  (compare (str val-1) (str val-2)))
                #_(compare val-1 val-2))]
        (if (and (= r 0) (seq indices))
          (recur (first indices) (rest indices))
          r)))))

(defn tx-data->zset [tx-data]
  (apply sset/sorted-set (mapv (fn [[e a v _tx add?]]
                                 [e a v add?])
                               tx-data)))



(defmacro compare-index [idx row-1-sym row-2-sym]
  `(let [t1#    (:tuple ~row-1-sym)
         val-1# (if (< ~idx (count t1#)) (nth t1# ~idx) (:wt ~row-1-sym))
         t2#    (:tuple ~row-2-sym)
         val-2# (if (< ~idx (count t2#)) (nth t2# ~idx) (:wt ~row-2-sym))
         res# (if (or (identical? val-1# :*) (identical? val-2# :*))
                0
                (if (identical? (type val-1#) (type val-2#))
                  (compare val-1# val-2#)
                  (compare (str val-1#) (str val-2#))))]
     res#))

(defmacro compare-row [cur-idx remaining row-1-sym row-2-sym]
  `(let [res# (compare-index ~cur-idx ~row-1-sym ~row-2-sym)]
     (if (not= 0 res#)
       res#
       ~(if (empty? remaining)
          0
          `(compare-row ~(first remaining) ~(rest remaining) ~row-1-sym ~row-2-sym)))))

(defmacro gen-comparator [indices]
  (let [row-1-sym (gensym)
        row-2-sym (gensym)
        x-forms `(compare-row ~(first indices) ~(rest indices) ~row-1-sym ~row-2-sym)]
    `(fn [~row-1-sym ~row-2-sym]
       (let [~row-1-sym (if (vector? ~row-1-sym)
                      (->ZSetVecEntry ~row-1-sym true)
                      ~row-1-sym)
             ~row-2-sym (if (vector? ~row-2-sym)
                          (->ZSetVecEntry ~row-2-sym true)
                          ~row-2-sym)]
         ~x-forms))))

(defmacro gen-op-zset [op]
  (let [op (if (record? op)
               op
               (eval op))]
      `(sset/sorted-set-by
        (gen-comparator ~(range (inc (count (dbsp/-to-vector (dbsp/-get-output-type op)))))))))

(defn mk-op-zset [op]
  (sset/sorted-set-by
   (mk-comparator (-> op dbsp/-get-output-type dbsp/-to-vector count inc range))))

(defn mk-view-zset [op]
  (sset/sorted-set-by
   (mk-simple-comparator (-> op dbsp/-get-output-type dbsp/-to-vector count range))))


(defn- get-join-indices [integrated-vars other-vars]
  (into []
        (comp
         (map-indexed vector)
         (map (fn [[idx var]]
                (when (and (symbol? var)
                           (contains? (set other-vars) var))
                  idx)))
         (filter some?))
        integrated-vars))

(defn mk-zset-init-fn-for-join [integrated-output other-output]
  (let [join-indices (get-join-indices integrated-output other-output)
        unused-indices (remove
                        #(contains? (set join-indices) %)
                        (range (inc (count integrated-output))))]
    (if (seq join-indices)
      #(sset/sorted-set-by (mk-comparator (into join-indices unused-indices)))
      #(sset/sorted-set-by (mk-comparator (-> integrated-output count inc range))))))


(defmacro gen-zset-init-body-for-join [integrated-output other-output]
  (let [join-indices (get-join-indices integrated-output other-output)
        unused-indices (remove
                        #(contains? (set join-indices) %)
                        (range (inc (count integrated-output))))]
    (if (seq join-indices)      
        `(sset/sorted-set-by (gen-comparator ~(into join-indices unused-indices)))
        `(sset/sorted-set-by (gen-comparator ~(-> integrated-output count inc range))))))

(defn add-zset-row [zset row]
  (let [tupl (subvec row 0 (dec (count row)))
        remove-row (conj tupl (not (last row)))
        remove? (if (and (set? zset)
                         (seq (sset/slice zset remove-row remove-row)))
                  true
                  (some #(when (= % remove-row) true) zset))]
    (if (true? remove?)
      (if (set? zset)
        (disj zset remove-row)
        (filterv #(not= remove-row %) zset))
      (conj zset row))))

(defn add-zsets [zset-1 zset-2]
  (let [[iterate-over add-to] (if (< (count zset-1)
                                     (count zset-2))
                                [zset-1 zset-2]
                                [zset-2 zset-1])]
    (reduce add-zset-row add-to iterate-over)))
